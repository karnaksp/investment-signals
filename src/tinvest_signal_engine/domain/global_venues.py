"""Pure domain models, cross-venue parity engine, and formatters for multi-venue data.

Supports OKX public L2 orderbooks/tape/funding/OI (crypto + 24/7 XAUT gold) and
TradingView batched global scanner (COMEX/NYMEX/ICE/SHFE China/DAX/HSI/Nikkei,
Binance/OKX perps, and US NASDAQ/NYSE official close + premarket + postmarket + VWAP).
"""

from __future__ import annotations

import html
import statistics
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.futures_expiration import (
    resolve_front_month_instrument,
)
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.text_utils import truncate_multiline_ellipsis
from tinvest_signal_engine.domain.us_market_calendar import (
    NY_TZ,
    is_premarket_older_than_regular,
    is_us_market_holiday,
    is_us_premarket_quote_fresh,
    parse_iso_utc,
)

if TYPE_CHECKING:
    from collections.abc import Sequence


def _opt_float(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return num


def _to_float(value: object, default: float = 0.0) -> float:
    parsed = _opt_float(value)
    return default if parsed is None else parsed


def _fmt_bps(value: float) -> str:
    if abs(value) < 0.5:
        return "0 б.п."
    return f"{signed_float(value, 0)} б.п."


def _fmt_pct(value: float, decimals: int = 2) -> str:
    threshold = 0.5 * (10 ** (-decimals))
    if abs(value) < threshold:
        return f"{0.0:.{decimals}f}%"
    return f"{signed_float(value, decimals)}%"


def _fmt_price(value: float) -> str:
    if abs(value) >= 1000:
        return f"{value:,.1f}".replace(",", " ")
    if abs(value) >= 10:
        return f"{value:.2f}"
    if abs(value) >= 1:
        return f"{value:.3f}"
    return f"{value:.4f}"


@dataclass(frozen=True, slots=True)
class ExternalOrderbookSummary:
    bid_price: float
    ask_price: float
    spread_bps: float
    bid_notional_top5: float
    ask_notional_top5: float
    obi_top5: float
    bid_notional_top20: float
    ask_notional_top20: float
    obi_top20: float

    def to_dict(self) -> dict[str, float]:
        return {
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "spread_bps": self.spread_bps,
            "bid_notional_top5": self.bid_notional_top5,
            "ask_notional_top5": self.ask_notional_top5,
            "obi_top5": self.obi_top5,
            "bid_notional_top20": self.bid_notional_top20,
            "ask_notional_top20": self.ask_notional_top20,
            "obi_top20": self.obi_top20,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ExternalOrderbookSummary:
        return cls(
            bid_price=_to_float(data.get("bid_price")),
            ask_price=_to_float(data.get("ask_price")),
            spread_bps=_to_float(data.get("spread_bps")),
            bid_notional_top5=_to_float(data.get("bid_notional_top5")),
            ask_notional_top5=_to_float(data.get("ask_notional_top5")),
            obi_top5=_to_float(data.get("obi_top5")),
            bid_notional_top20=_to_float(data.get("bid_notional_top20")),
            ask_notional_top20=_to_float(data.get("ask_notional_top20")),
            obi_top20=_to_float(data.get("obi_top20")),
        )


@dataclass(frozen=True, slots=True)
class ExternalTapeSummary:
    trades_count: int
    buy_notional: float
    sell_notional: float
    net_delta_notional: float
    buy_ratio_pct: float
    largest_trade_notional: float
    window_seconds: float

    def to_dict(self) -> dict[str, int | float]:
        return {
            "trades_count": self.trades_count,
            "buy_notional": self.buy_notional,
            "sell_notional": self.sell_notional,
            "net_delta_notional": self.net_delta_notional,
            "buy_ratio_pct": self.buy_ratio_pct,
            "largest_trade_notional": self.largest_trade_notional,
            "window_seconds": self.window_seconds,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ExternalTapeSummary:
        return cls(
            trades_count=int(_to_float(data.get("trades_count"))),
            buy_notional=_to_float(data.get("buy_notional")),
            sell_notional=_to_float(data.get("sell_notional")),
            net_delta_notional=_to_float(data.get("net_delta_notional")),
            buy_ratio_pct=_to_float(data.get("buy_ratio_pct"), 50.0),
            largest_trade_notional=_to_float(data.get("largest_trade_notional")),
            window_seconds=_to_float(data.get("window_seconds")),
        )


@dataclass(frozen=True, slots=True)
class ExternalVenueQuote:
    venue: str
    symbol: str
    asset_group: str  # crypto | metals | energy | us_equity | index
    local_tickers: tuple[str, ...]
    label_ru: str
    price: float
    official_close: float | None = None
    premarket_price: float | None = None
    postmarket_price: float | None = None
    vwap: float | None = None
    rsi_14: float | None = None
    change_pct: float | None = None
    change_1m_pct: float | None = None
    change_5m_pct: float | None = None
    volume_24h: float | None = None
    funding_rate_bps: float | None = None
    open_interest_usd: float | None = None
    orderbook: ExternalOrderbookSummary | None = None
    tape: ExternalTapeSummary | None = None
    captured_at: str = ""
    premarket_time: str = ""
    postmarket_time: str = ""
    regular_time: str = ""
    premarket_volume: float | None = None
    premarket_change_pct: float | None = None
    update_mode: str = ""
    open_interest_contracts: float | None = None
    open_interest_delta: float | None = None
    relative_volume_10d: float | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "venue": self.venue,
            "symbol": self.symbol,
            "asset_group": self.asset_group,
            "local_tickers": list(self.local_tickers),
            "label_ru": self.label_ru,
            "price": self.price,
            "official_close": self.official_close,
            "premarket_price": self.premarket_price,
            "postmarket_price": self.postmarket_price,
            "vwap": self.vwap,
            "rsi_14": self.rsi_14,
            "change_pct": self.change_pct,
            "change_1m_pct": self.change_1m_pct,
            "change_5m_pct": self.change_5m_pct,
            "volume_24h": self.volume_24h,
            "funding_rate_bps": self.funding_rate_bps,
            "open_interest_usd": self.open_interest_usd,
            "orderbook": self.orderbook.to_dict() if self.orderbook is not None else None,
            "tape": self.tape.to_dict() if self.tape is not None else None,
            "captured_at": self.captured_at,
            "premarket_time": self.premarket_time,
            "postmarket_time": self.postmarket_time,
            "regular_time": self.regular_time,
            "premarket_volume": self.premarket_volume,
            "premarket_change_pct": self.premarket_change_pct,
            "update_mode": self.update_mode,
            "open_interest_contracts": self.open_interest_contracts,
            "open_interest_delta": self.open_interest_delta,
            "relative_volume_10d": self.relative_volume_10d,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ExternalVenueQuote:
        raw_tickers = data.get("local_tickers")
        tickers = (
            tuple(str(item) for item in raw_tickers if item)
            if isinstance(raw_tickers, (list, tuple))
            else ()
        )
        raw_ob = data.get("orderbook")
        raw_tape = data.get("tape")
        return cls(
            venue=str(data.get("venue") or ""),
            symbol=str(data.get("symbol") or ""),
            asset_group=str(data.get("asset_group") or ""),
            local_tickers=tickers,
            label_ru=str(data.get("label_ru") or ""),
            price=_to_float(data.get("price")),
            official_close=_opt_float(data.get("official_close")),
            premarket_price=_opt_float(data.get("premarket_price")),
            postmarket_price=_opt_float(data.get("postmarket_price")),
            vwap=_opt_float(data.get("vwap")),
            rsi_14=_opt_float(data.get("rsi_14")),
            change_pct=_opt_float(data.get("change_pct")),
            change_1m_pct=_opt_float(data.get("change_1m_pct")),
            change_5m_pct=_opt_float(data.get("change_5m_pct")),
            volume_24h=_opt_float(data.get("volume_24h")),
            funding_rate_bps=_opt_float(data.get("funding_rate_bps")),
            open_interest_usd=_opt_float(data.get("open_interest_usd")),
            orderbook=(
                ExternalOrderbookSummary.from_dict(raw_ob)
                if isinstance(raw_ob, Mapping)
                else None
            ),
            tape=(
                ExternalTapeSummary.from_dict(raw_tape)
                if isinstance(raw_tape, Mapping)
                else None
            ),
            captured_at=str(data.get("captured_at") or ""),
            premarket_time=str(data.get("premarket_time") or ""),
            postmarket_time=str(data.get("postmarket_time") or ""),
            regular_time=str(data.get("regular_time") or ""),
            premarket_volume=_opt_float(data.get("premarket_volume")),
            premarket_change_pct=_opt_float(data.get("premarket_change_pct")),
            update_mode=str(data.get("update_mode") or ""),
            open_interest_contracts=_opt_float(data.get("open_interest_contracts")),
            open_interest_delta=_opt_float(data.get("open_interest_delta")),
            relative_volume_10d=_opt_float(data.get("relative_volume_10d")),
        )


TROY_OUNCE_GRAMS = 31.1034768


@dataclass(frozen=True, slots=True)
class BasisHistoryStats:
    """Rolling distribution stats of local-vs-external basis (in bps)."""

    local_ticker: str
    sample_count: int
    median_bps: float
    mad_bps: float
    std_bps: float
    p10_bps: float
    p90_bps: float

    def to_dict(self) -> dict[str, object]:
        return {
            "local_ticker": self.local_ticker,
            "sample_count": self.sample_count,
            "median_bps": self.median_bps,
            "mad_bps": self.mad_bps,
            "std_bps": self.std_bps,
            "p10_bps": self.p10_bps,
            "p90_bps": self.p90_bps,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> BasisHistoryStats:
        return cls(
            local_ticker=str(data.get("local_ticker") or ""),
            sample_count=int(_to_float(data.get("sample_count"))),
            median_bps=_to_float(data.get("median_bps")),
            mad_bps=_to_float(data.get("mad_bps")),
            std_bps=_to_float(data.get("std_bps")),
            p10_bps=_to_float(data.get("p10_bps")),
            p90_bps=_to_float(data.get("p90_bps")),
        )


def _percentile(sorted_vals: Sequence[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    pos = (len(sorted_vals) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = pos - lo
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * frac


def compute_basis_history_stats(
    local_ticker: str,
    samples: Sequence[float],
) -> BasisHistoryStats | None:
    """Compute robust rolling basis statistics from at least 2 numeric samples."""
    clean = sorted(float(x) for x in samples if x is not None and not isinstance(x, bool))
    if len(clean) < 2:
        return None
    med = float(statistics.median(clean))
    abs_devs = [abs(x - med) for x in clean]
    mad = 1.4826 * float(statistics.median(abs_devs))
    std = float(statistics.stdev(clean))
    return BasisHistoryStats(
        local_ticker=local_ticker.strip().upper(),
        sample_count=len(clean),
        median_bps=round(med, 2),
        mad_bps=round(mad, 2),
        std_bps=round(std, 2),
        p10_bps=round(_percentile(clean, 0.10), 2),
        p90_bps=round(_percentile(clean, 0.90), 2),
    )


def compute_basis_zscore(
    basis_bps: float,
    stats: BasisHistoryStats | None,
    *,
    min_samples: int = 20,
) -> float | None:
    """Return robust basis Z-score clamped to [-12, 12], or None on cold-start."""
    if stats is None or stats.sample_count < min_samples:
        return None
    scale = max(stats.mad_bps, stats.std_bps, 10.0)
    z = (basis_bps - stats.median_bps) / scale
    return round(max(-12.0, min(12.0, z)), 2)


def merge_external_venue_quotes(
    existing: Sequence[ExternalVenueQuote],
    fresh: Sequence[ExternalVenueQuote],
) -> tuple[ExternalVenueQuote, ...]:
    """Merge fast-tick quotes into existing full snapshot, preserving optional slow fields."""
    if not fresh:
        return tuple(existing)
    existing_by_key = {(q.venue, q.symbol): q for q in existing}
    merged_fresh: dict[tuple[str, str], ExternalVenueQuote] = {}
    for fq in fresh:
        key = (fq.venue, fq.symbol)
        prev = existing_by_key.get(key)
        if prev is not None:
            merged_fresh[key] = ExternalVenueQuote(
                venue=fq.venue,
                symbol=fq.symbol,
                asset_group=fq.asset_group or prev.asset_group,
                local_tickers=fq.local_tickers or prev.local_tickers,
                label_ru=fq.label_ru or prev.label_ru,
                price=fq.price,
                official_close=fq.official_close if fq.official_close is not None else prev.official_close,
                premarket_price=fq.premarket_price if fq.premarket_price is not None else prev.premarket_price,
                postmarket_price=fq.postmarket_price if fq.postmarket_price is not None else prev.postmarket_price,
                vwap=fq.vwap if fq.vwap is not None else prev.vwap,
                rsi_14=fq.rsi_14 if fq.rsi_14 is not None else prev.rsi_14,
                change_pct=fq.change_pct if fq.change_pct is not None else prev.change_pct,
                change_1m_pct=fq.change_1m_pct if fq.change_1m_pct is not None else prev.change_1m_pct,
                change_5m_pct=fq.change_5m_pct if fq.change_5m_pct is not None else prev.change_5m_pct,
                volume_24h=fq.volume_24h if fq.volume_24h is not None else prev.volume_24h,
                funding_rate_bps=fq.funding_rate_bps if fq.funding_rate_bps is not None else prev.funding_rate_bps,
                open_interest_usd=fq.open_interest_usd if fq.open_interest_usd is not None else prev.open_interest_usd,
                orderbook=fq.orderbook if fq.orderbook is not None else prev.orderbook,
                tape=fq.tape if fq.tape is not None else prev.tape,
                captured_at=fq.captured_at or prev.captured_at,
                premarket_time=fq.premarket_time or prev.premarket_time,
                postmarket_time=fq.postmarket_time or prev.postmarket_time,
                regular_time=fq.regular_time or prev.regular_time,
                premarket_volume=fq.premarket_volume if fq.premarket_volume is not None else prev.premarket_volume,
                premarket_change_pct=(
                    fq.premarket_change_pct
                    if fq.premarket_change_pct is not None
                    else prev.premarket_change_pct
                ),
                update_mode=fq.update_mode or prev.update_mode,
                open_interest_contracts=(
                    fq.open_interest_contracts
                    if fq.open_interest_contracts is not None
                    else prev.open_interest_contracts
                ),
                open_interest_delta=(
                    fq.open_interest_delta
                    if fq.open_interest_delta is not None
                    else prev.open_interest_delta
                ),
                relative_volume_10d=(
                    fq.relative_volume_10d
                    if fq.relative_volume_10d is not None
                    else prev.relative_volume_10d
                ),
            )
        else:
            merged_fresh[key] = fq

    out: list[ExternalVenueQuote] = []
    seen: set[tuple[str, str]] = set()
    for eq in existing:
        key = (eq.venue, eq.symbol)
        out.append(merged_fresh.get(key, eq))
        seen.add(key)
    out.extend(fq for key, fq in merged_fresh.items() if key not in seen)
    return tuple(out)


@dataclass(frozen=True, slots=True)
class CrossVenueComparison:
    asset_group: str
    label_ru: str
    venue: str
    external_symbol: str
    local_ticker: str
    external_price: float
    local_price: float
    basis_bps: float | None
    anchor_price: float | None
    anchor_label: str
    obi_top5: float | None
    tape_buy_ratio_pct: float | None
    funding_rate_bps: float | None
    vwap: float | None
    note_ru: str
    median_basis_bps: float | None = None
    basis_zscore: float | None = None
    basis_sample_count: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "asset_group": self.asset_group,
            "label_ru": self.label_ru,
            "venue": self.venue,
            "external_symbol": self.external_symbol,
            "local_ticker": self.local_ticker,
            "external_price": self.external_price,
            "local_price": self.local_price,
            "basis_bps": self.basis_bps,
            "anchor_price": self.anchor_price,
            "anchor_label": self.anchor_label,
            "obi_top5": self.obi_top5,
            "tape_buy_ratio_pct": self.tape_buy_ratio_pct,
            "funding_rate_bps": self.funding_rate_bps,
            "vwap": self.vwap,
            "note_ru": self.note_ru,
            "median_basis_bps": self.median_basis_bps,
            "basis_zscore": self.basis_zscore,
            "basis_sample_count": self.basis_sample_count,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CrossVenueComparison:
        return cls(
            asset_group=str(data.get("asset_group") or ""),
            label_ru=str(data.get("label_ru") or ""),
            venue=str(data.get("venue") or ""),
            external_symbol=str(data.get("external_symbol") or ""),
            local_ticker=str(data.get("local_ticker") or ""),
            external_price=_to_float(data.get("external_price")),
            local_price=_to_float(data.get("local_price")),
            basis_bps=_opt_float(data.get("basis_bps")),
            anchor_price=_opt_float(data.get("anchor_price")),
            anchor_label=str(data.get("anchor_label") or ""),
            obi_top5=_opt_float(data.get("obi_top5")),
            tape_buy_ratio_pct=_opt_float(data.get("tape_buy_ratio_pct")),
            funding_rate_bps=_opt_float(data.get("funding_rate_bps")),
            vwap=_opt_float(data.get("vwap")),
            note_ru=str(data.get("note_ru") or ""),
            median_basis_bps=_opt_float(data.get("median_basis_bps")),
            basis_zscore=_opt_float(data.get("basis_zscore")),
            basis_sample_count=int(_to_float(data.get("basis_sample_count"))),
        )


@dataclass(frozen=True, slots=True)
class CrossVenueSignal:
    signal_type: str
    ticker: str
    venue: str
    external_symbol: str
    entry_price: float
    anchor_price: float
    basis_bps: float
    reason_ru: str

    def to_dict(self) -> dict[str, object]:
        return {
            "signal_type": self.signal_type,
            "ticker": self.ticker,
            "venue": self.venue,
            "external_symbol": self.external_symbol,
            "entry_price": self.entry_price,
            "anchor_price": self.anchor_price,
            "basis_bps": self.basis_bps,
            "reason_ru": self.reason_ru,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CrossVenueSignal:
        return cls(
            signal_type=str(data.get("signal_type") or ""),
            ticker=str(data.get("ticker") or ""),
            venue=str(data.get("venue") or ""),
            external_symbol=str(data.get("external_symbol") or ""),
            entry_price=_to_float(data.get("entry_price")),
            anchor_price=_to_float(data.get("anchor_price")),
            basis_bps=_to_float(data.get("basis_bps")),
            reason_ru=str(data.get("reason_ru") or ""),
        )


@dataclass(frozen=True, slots=True)
class CrossVenueSnapshot:
    comparisons: tuple[CrossVenueComparison, ...]
    signals: tuple[CrossVenueSignal, ...]
    venue_counts: dict[str, int]
    updated_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "comparisons": [c.to_dict() for c in self.comparisons],
            "signals": [s.to_dict() for s in self.signals],
            "venue_counts": dict(self.venue_counts),
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CrossVenueSnapshot:
        raw_comps = data.get("comparisons")
        raw_sigs = data.get("signals")
        raw_counts = data.get("venue_counts")
        return cls(
            comparisons=(
                tuple(
                    CrossVenueComparison.from_dict(x)
                    for x in raw_comps
                    if isinstance(x, Mapping)
                )
                if isinstance(raw_comps, list)
                else ()
            ),
            signals=(
                tuple(
                    CrossVenueSignal.from_dict(x)
                    for x in raw_sigs
                    if isinstance(x, Mapping)
                )
                if isinstance(raw_sigs, list)
                else ()
            ),
            venue_counts=(
                {str(k): int(_to_float(v)) for k, v in raw_counts.items()}
                if isinstance(raw_counts, Mapping)
                else {}
            ),
            updated_at=str(data.get("updated_at") or ""),
        )


_MOEX_FUT_ROOT_ALIASES: dict[str, tuple[str, ...]] = {
    "BR": ("BM", "BR"),
    "BM": ("BM", "BR"),
    "GD": ("GD",),
    "SV": ("SV",),
    "NG": ("NG",),
    "PT": ("PT",),
    "PD": ("PD",),
}


_MOEX_FUT_MONTH_CODES = frozenset("FGHJKMNQUVXZ")


def _is_expiring_moex_future(ticker: str) -> bool:
    """Return True for expiring 4-char FORTS contract codes like ``NGZ6``, ``PDH7``, ``BMF7``."""
    t = (ticker or "").strip().upper()
    return len(t) == 4 and t[2] in _MOEX_FUT_MONTH_CODES and t[3].isdigit()


def lookup_local_price(
    ticker: str,
    moex_prices: Mapping[str, Mapping[str, float]],
) -> tuple[str, float, float | None] | None:
    """Resolve ``(display_ticker, last_price, change_pct)`` from Redis ``moex_prices``."""
    target = (ticker or "").strip()
    if not target or not moex_prices:
        return None
    target_u = target.upper()

    active_prices = {
        key: rec
        for key, rec in moex_prices.items()
        if isinstance(rec, Mapping) and _to_float(rec.get("last")) > 0
    }
    if not active_prices:
        return None

    for key, rec in active_prices.items():
        base = key.split("_", maxsplit=1)[0]
        if base.upper() == target_u:
            return base, _to_float(rec.get("last")), _opt_float(rec.get("change_pct"))

    if target_u in _MOEX_FUT_ROOT_ALIASES:
        resolved = resolve_front_month_instrument(target_u, available_keys=active_prices.keys())
        if resolved and resolved in active_prices:
            rec = active_prices[resolved]
            return resolved.split("_", maxsplit=1)[0], _to_float(rec.get("last")), _opt_float(rec.get("change_pct"))
        # Fallback if resolve_front_month_instrument returned a calendar guess not in active_prices
        prefixes = _MOEX_FUT_ROOT_ALIASES[target_u]
        for key in sorted(active_prices):
            ku = key.upper()
            if "_SPBFUT" not in ku:
                continue
            sym = ku.split("_", maxsplit=1)[0]
            if len(sym) == 4 and sym[:2] in prefixes and sym[2] in _MOEX_FUT_MONTH_CODES and sym[3].isdigit():
                rec = active_prices[key]
                return key.split("_", maxsplit=1)[0], _to_float(rec.get("last")), _opt_float(rec.get("change_pct"))
    return None


def _is_comparable_usd_scale(local_px: float, ref_px: float) -> bool:
    if local_px <= 0 or ref_px <= 0:
        return False
    ratio = local_px / ref_px
    return 0.5 <= ratio <= 2.0


def _compute_synthetic_rub_metal_comparisons(
    moex_prices: Mapping[str, Mapping[str, float]],
    stats_map: Mapping[str, BasisHistoryStats],
) -> list[CrossVenueComparison]:
    """Compute synthetic RUB/g metal parity comparisons (GL vs GD*Si/1000/31.1, GLDRUBF/SLVRUBF)."""
    if not moex_prices:
        return []
    by_sym: dict[str, float] = {}
    for key, rec in moex_prices.items():
        if not isinstance(rec, Mapping):
            continue
        px = _to_float(rec.get("last"))
        if px > 0:
            sym = key.split("_", maxsplit=1)[0].upper()
            by_sym[sym] = px

    out: list[CrossVenueComparison] = []

    def _append_parity(local_sym: str, label_ru: str, ext_sym: str, fair_rub: float, local_px: float) -> None:
        if fair_rub <= 0 or local_px <= 0:
            return
        basis_bps = round(((local_px - fair_rub) / fair_rub) * 10_000.0, 1)
        st = stats_map.get(local_sym.upper())
        z = compute_basis_zscore(basis_bps, st)
        med = st.median_bps if st is not None else None
        cnt = st.sample_count if st is not None else 0
        note_ru = f"Базис к синтетике {ext_sym}: {_fmt_bps(basis_bps)}"
        if z is not None and med is not None:
            note_ru += f" (норма {_fmt_bps(med)}, Z={signed_float(z, 1)})"
        out.append(
            CrossVenueComparison(
                asset_group="metals_rub",
                label_ru=label_ru,
                venue="MOEX_SYNTH",
                external_symbol=ext_sym,
                local_ticker=local_sym,
                external_price=round(fair_rub, 2),
                local_price=local_px,
                basis_bps=basis_bps,
                anchor_price=round(fair_rub, 2),
                anchor_label=ext_sym,
                obi_top5=None,
                tape_buy_ratio_pct=None,
                funding_rate_bps=None,
                vwap=None,
                note_ru=note_ru,
                median_basis_bps=med,
                basis_zscore=z,
                basis_sample_count=cnt,
            )
        )

    # Same-expiry FORTS triples: GL{exp} vs GD{exp} * (SI{exp} / 1000) / 31.1034768
    for sym, gl_px in sorted(by_sym.items()):
        if len(sym) == 4 and sym.startswith("GL") and sym[2] in _MOEX_FUT_MONTH_CODES and sym[3].isdigit():
            exp = sym[2:]
            gd_px = by_sym.get(f"GD{exp}")
            si_px = by_sym.get(f"SI{exp}")
            if gd_px and si_px:
                fair_rub = gd_px * (si_px / 1000.0) / TROY_OUNCE_GRAMS
                _append_parity(
                    sym,
                    f"Золото RUB {sym} (синтетика)",
                    f"GD{exp}*SI{exp}/31.1",
                    fair_rub,
                    gl_px,
                )

    # Optional perpetuals: GLDRUBF / SLVRUBF vs front GD/SV * USDRUBF / 31.1034768
    usdrubf = by_sym.get("USDRUBF")
    if usdrubf and usdrubf > 0:
        gldrubf = by_sym.get("GLDRUBF")
        if gldrubf:
            gd_hit = lookup_local_price("GD", moex_prices)
            if gd_hit is not None:
                fair_rub = gd_hit[1] * usdrubf / TROY_OUNCE_GRAMS
                _append_parity(
                    "GLDRUBF",
                    "Золото GLDRUBF (синтетика)",
                    f"{gd_hit[0]}*USDRUBF/31.1",
                    fair_rub,
                    gldrubf,
                )
        slvrubf = by_sym.get("SLVRUBF")
        if slvrubf:
            sv_hit = lookup_local_price("SV", moex_prices)
            if sv_hit is not None:
                fair_rub = sv_hit[1] * usdrubf / TROY_OUNCE_GRAMS
                _append_parity(
                    "SLVRUBF",
                    "Серебро SLVRUBF (синтетика)",
                    f"{sv_hit[0]}*USDRUBF/31.1",
                    fair_rub,
                    slvrubf,
                )
    return out


_PERP_24H_CHANGE_VENUES: frozenset[str] = frozenset(
    {"OKX", "BINANCE", "BYBIT", "HYPERLIQUID", "OSTIUM"}
)


def _lookup_local_5m_change(
    local_sym: str,
    moex_prices: Mapping[str, Mapping[str, float]],
) -> float | None:
    clean = (local_sym or "").strip().upper()
    if not clean or not moex_prices:
        return None
    for key in (f"{clean}_SPBFUT", f"{clean}_TQBR", clean):
        rec = moex_prices.get(key)
        if isinstance(rec, Mapping):
            val = _opt_float(rec.get("change_5m_pct"))
            if val is not None:
                return val
    return None


def compute_cross_venue_snapshot(
    external_quotes: Sequence[ExternalVenueQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    basis_stats: Mapping[str, BasisHistoryStats] | None = None,
    updated_at: str = "",
) -> CrossVenueSnapshot:
    """Compute basis comparisons and cross-venue alpha signals across OKX, TV, and MOEX/Neo."""
    comparisons: list[CrossVenueComparison] = []
    signals: list[CrossVenueSignal] = []
    venue_counts: dict[str, int] = {}
    stats_map = {k.upper(): v for k, v in (basis_stats or {}).items()}

    for q in external_quotes:
        if q.venue:
            venue_counts[q.venue] = venue_counts.get(q.venue, 0) + 1

    # Index external anchors for multi-venue metal confirmation (exclude 24/7 rolling-24h perp baselines)
    metal_changes_by_target: dict[str, list[tuple[str, float]]] = {}
    for q in external_quotes:
        if (
            q.asset_group in {"metals", "energy"}
            and q.change_pct is not None
            and q.venue.upper() not in _PERP_24H_CHANGE_VENUES
        ):
            for lt in q.local_tickers:
                metal_changes_by_target.setdefault(lt.upper(), []).append((q.venue, q.change_pct))

    seen_signal_keys: set[tuple[str, str]] = set()

    def _emit(sig: CrossVenueSignal) -> None:
        skey = (sig.signal_type, sig.ticker.upper())
        if skey in seen_signal_keys:
            return
        seen_signal_keys.add(skey)
        signals.append(sig)

    for q in external_quotes:
        if q.price <= 0:
            continue
        is_shfe = q.venue == "SHFE" or q.symbol.upper().startswith("SHFE:")
        anchor_px: float | None
        anchor_label: str
        if q.asset_group == "us_equity":
            if q.postmarket_price and q.postmarket_price > 0:
                anchor_px, anchor_label = q.postmarket_price, "US Post"
            elif (
                q.premarket_price
                and q.premarket_price > 0
                and not is_premarket_older_than_regular(q)
            ):
                anchor_px, anchor_label = q.premarket_price, "US Pre"
            elif q.official_close and q.official_close > 0:
                anchor_px, anchor_label = q.official_close, "US Close"
            else:
                anchor_px, anchor_label = q.price, "US Last"
        elif is_shfe:
            anchor_px, anchor_label = q.official_close or q.price, "SHFE Китай"
        else:
            anchor_px, anchor_label = q.price, q.venue

        obi5 = q.orderbook.obi_top5 if q.orderbook is not None else None
        buy_pct = q.tape.buy_ratio_pct if q.tape is not None else None

        for lt in q.local_tickers:
            local_hit = lookup_local_price(lt, moex_prices)
            if local_hit is None:
                continue
            local_sym, local_px, local_chg = local_hit

            is_expiring_local = _is_expiring_moex_future(local_sym)
            basis_bps: float | None = None
            note_ru = ""

            med_basis: float | None = None
            z_basis: float | None = None
            sample_cnt = 0
            if (
                not is_shfe
                and not is_expiring_local
                and anchor_px is not None
                and _is_comparable_usd_scale(local_px, anchor_px)
            ):
                basis_bps = round(((local_px - anchor_px) / anchor_px) * 10_000.0, 1)
                note_ru = f"Базис к {anchor_label}: {_fmt_bps(basis_bps)}"
                st = stats_map.get(local_sym.upper())
                if st is not None:
                    med_basis = st.median_bps
                    sample_cnt = st.sample_count
                    z_basis = compute_basis_zscore(basis_bps, st)
                    if z_basis is not None:
                        note_ru += f" (норма {_fmt_bps(med_basis)}, Z={signed_float(z_basis, 1)})"
            elif q.change_pct is not None and local_chg is not None:
                gap_pct = q.change_pct - local_chg
                note_ru = f"Δ% к {anchor_label}: {_fmt_pct(gap_pct)}"

            comparisons.append(
                CrossVenueComparison(
                    asset_group=q.asset_group,
                    label_ru=q.label_ru,
                    venue=q.venue,
                    external_symbol=q.symbol,
                    local_ticker=local_sym,
                    external_price=q.price,
                    local_price=local_px,
                    basis_bps=basis_bps,
                    anchor_price=anchor_px,
                    anchor_label=anchor_label,
                    obi_top5=obi5,
                    tape_buy_ratio_pct=buy_pct,
                    funding_rate_bps=q.funding_rate_bps,
                    vwap=q.vwap,
                    note_ru=note_ru,
                    median_basis_bps=med_basis,
                    basis_zscore=z_basis,
                    basis_sample_count=sample_cnt,
                )
            )

            # 1. Crypto OKX Lead-Lag (live orderbook OBI + tape delta vs local Neo/MOEX)
            if (
                q.asset_group == "crypto"
                and q.venue == "OKX"
                and basis_bps is not None
                and obi5 is not None
                and buy_pct is not None
            ):
                if (obi5 >= 0.30 and buy_pct >= 62.0 and basis_bps <= -20.0) or (
                    basis_bps <= -45.0 and obi5 >= 0.15 and buy_pct >= 55.0
                ):
                    _emit(
                        CrossVenueSignal(
                            signal_type="global_crypto_lead_lag_long",
                            ticker=local_sym,
                            venue=q.venue,
                            external_symbol=q.symbol,
                            entry_price=local_px,
                            anchor_price=q.price,
                            basis_bps=basis_bps,
                            reason_ru=(
                                f"OKX {q.symbol}: покупки {buy_pct:.0f}%, OBI {signed_float(obi5, 2)}, "
                                f"{local_sym} отстаёт на {_fmt_bps(basis_bps)}"
                            ),
                        )
                    )
                elif (obi5 <= -0.30 and buy_pct <= 38.0 and basis_bps >= 20.0) or (
                    basis_bps >= 45.0 and obi5 <= -0.15 and buy_pct <= 45.0
                ):
                    _emit(
                        CrossVenueSignal(
                            signal_type="global_crypto_lead_lag_short",
                            ticker=local_sym,
                            venue=q.venue,
                            external_symbol=q.symbol,
                            entry_price=local_px,
                            anchor_price=q.price,
                            basis_bps=basis_bps,
                            reason_ru=(
                                f"OKX {q.symbol}: покупки {buy_pct:.0f}%, OBI {signed_float(obi5, 2)}, "
                                f"{local_sym} выше мира на {_fmt_bps(basis_bps)}"
                            ),
                        )
                    )

            # 2. US Close / Pre / Post anchor reversion for Neo & SP500F / QQQF
            if (
                q.asset_group == "us_equity"
                and basis_bps is not None
                and anchor_px is not None
                and 80.0 <= abs(basis_bps) <= 1200.0
            ):
                if basis_bps <= -80.0:
                    _emit(
                        CrossVenueSignal(
                            signal_type="us_close_anchor_reversion_long",
                            ticker=local_sym,
                            venue=q.venue,
                            external_symbol=q.symbol,
                            entry_price=local_px,
                            anchor_price=anchor_px,
                            basis_bps=basis_bps,
                            reason_ru=(
                                f"{local_sym} ниже якоря {anchor_label} ({_fmt_price(anchor_px)}) "
                                f"на {_fmt_bps(basis_bps)} — магнит вверх"
                            ),
                        )
                    )
                else:
                    _emit(
                        CrossVenueSignal(
                            signal_type="us_close_anchor_reversion_short",
                            ticker=local_sym,
                            venue=q.venue,
                            external_symbol=q.symbol,
                            entry_price=local_px,
                            anchor_price=anchor_px,
                            basis_bps=basis_bps,
                            reason_ru=(
                                f"{local_sym} выше якоря {anchor_label} ({_fmt_price(anchor_px)}) "
                                f"на {_fmt_bps(basis_bps)} — магнит вниз"
                            ),
                        )
                    )

            # 3. Metals / Energy COMEX + SHFE China / OKX XAUT divergence vs MOEX
            if q.asset_group in {"metals", "energy"}:
                if (
                    not is_shfe
                    and basis_bps is not None
                    and abs(basis_bps) >= 60.0
                    and abs(basis_bps) <= 1200.0
                ):
                    if basis_bps <= -60.0:
                        _emit(
                            CrossVenueSignal(
                                signal_type="global_metal_anchor_divergence_long",
                                ticker=local_sym,
                                venue=q.venue,
                                external_symbol=q.symbol,
                                entry_price=local_px,
                                anchor_price=q.vwap or q.price,
                                basis_bps=basis_bps,
                                reason_ru=(
                                    f"{local_sym} отстаёт от {q.venue} {q.symbol} "
                                    f"на {_fmt_bps(basis_bps)}"
                                ),
                            )
                        )
                    else:
                        _emit(
                            CrossVenueSignal(
                                signal_type="global_metal_anchor_divergence_short",
                                ticker=local_sym,
                                venue=q.venue,
                                external_symbol=q.symbol,
                                entry_price=local_px,
                                anchor_price=q.vwap or q.price,
                                basis_bps=basis_bps,
                                reason_ru=(
                                    f"{local_sym} выше {q.venue} {q.symbol} "
                                    f"на {_fmt_bps(basis_bps)}"
                                ),
                            )
                        )
                elif q.change_pct is not None and local_chg is not None:
                    if q.venue.upper() in _PERP_24H_CHANGE_VENUES:
                        continue
                    peers = metal_changes_by_target.get(lt.upper(), [])
                    same_dir = [chg for _, chg in peers if chg * q.change_pct > 0]
                    gap_pct = q.change_pct - local_chg
                    confirmed_multi = len(same_dir) >= 2 and abs(gap_pct) >= 0.70
                    single_strong = not is_shfe and abs(gap_pct) >= 1.20
                    if confirmed_multi or single_strong:
                        local_5m = _lookup_local_5m_change(local_sym, moex_prices)
                        if gap_pct < 0 and local_5m is not None and local_5m >= 0.15:
                            continue
                        if gap_pct > 0 and local_5m is not None and local_5m <= -0.15:
                            continue
                        gap_bps = round(gap_pct * 100.0, 1)
                        sig_type = (
                            "global_metal_anchor_divergence_long"
                            if gap_pct > 0
                            else "global_metal_anchor_divergence_short"
                        )
                        prefix = "Синхронно " if confirmed_multi else ""
                        _emit(
                            CrossVenueSignal(
                                signal_type=sig_type,
                                ticker=local_sym,
                                venue=q.venue,
                                external_symbol=q.symbol,
                                entry_price=local_px,
                                anchor_price=q.price,
                                basis_bps=gap_bps,
                                reason_ru=(
                                    f"{prefix}{q.venue}/{lt}: мир {_fmt_pct(q.change_pct)} "
                                    f"vs {local_sym} {_fmt_pct(local_chg)} (Δ {_fmt_pct(gap_pct)})"
                                ),
                            )
                        )

    comparisons.extend(_compute_synthetic_rub_metal_comparisons(moex_prices, stats_map))
    signals.sort(key=lambda s: abs(s.basis_bps), reverse=True)
    snap_ts = updated_at or next((q.captured_at for q in external_quotes if q.captured_at), "")
    return CrossVenueSnapshot(
        comparisons=tuple(comparisons),
        signals=tuple(signals),
        venue_counts=venue_counts,
        updated_at=snap_ts,
    )


def format_global_venues_html(
    snapshot: CrossVenueSnapshot,
    quotes: Sequence[ExternalVenueQuote],
) -> str:
    """Render concise Russian Telegram HTML summary for /divergence, /global, /venues, /neo, /crypto."""
    if not quotes:
        return ""
    lines = ["\n<b>🌐 Глобальные площадки (OKX + COMEX/SHFE/США)</b>"]
    if snapshot.venue_counts:
        summary = ", ".join(f"{html.escape(k)}: {v}" for k, v in sorted(snapshot.venue_counts.items()))
        lines.append(f"<i>Потоки: {summary}</i>")

    # 1. Crypto OKX (orderbook + tape + funding) vs MOEX/Neo
    crypto_rows = [q for q in quotes if q.venue == "OKX" and q.asset_group == "crypto"][:5]
    if crypto_rows:
        lines.append("\n<b>Крипто · OKX (стакан + лента + фандинг):</b>")
        comp_by_ext: dict[str, list[CrossVenueComparison]] = {}
        for c in snapshot.comparisons:
            if c.venue == "OKX" and c.asset_group == "crypto":
                comp_by_ext.setdefault(c.external_symbol, []).append(c)
        for q in crypto_rows:
            bits = [f"<b>{_fmt_price(q.price)}</b>"]
            if q.orderbook is not None:
                bits.append(f"OBI {signed_float(q.orderbook.obi_top5, 2)}")
            if q.tape is not None:
                bits.append(f"покупки {q.tape.buy_ratio_pct:.0f}%")
            if q.funding_rate_bps is not None:
                bits.append(f"фунд {_fmt_bps(q.funding_rate_bps)}")
            loc_bits = [
                f"{c.local_ticker} {_fmt_bps(c.basis_bps)}"
                for c in comp_by_ext.get(q.symbol, [])[:2]
                if c.basis_bps is not None
            ]
            tail = f" | MOEX: {', '.join(loc_bits)}" if loc_bits else ""
            lines.append(f"• <b>{html.escape(q.symbol.replace('-USDT-SWAP', ''))}</b>: {' · '.join(bits)}{html.escape(tail)}")

    # 2. Metals & Energy: Real-time spot (OANDA/TVC) + COMEX / SHFE China / OKX XAUT 24/7 + synthetic RUB gold
    metal_symbols = (
        "OANDA:XAUUSD",
        "OANDA:XAGUSD",
        "TVC:PLATINUM",
        "TVC:PALLADIUM",
        "TVC:UKOIL",
        "OANDA:NATGASUSD",
        "COMEX:GC1!",
        "COMEX:SI1!",
        "SHFE:AU1!",
        "SHFE:AG1!",
        "NYMEX:NG1!",
        "XAUT-USDT",
    )
    metal_by_sym = {q.symbol: q for q in quotes if q.asset_group in {"metals", "energy"} and q.symbol in metal_symbols}
    metal_rows = [metal_by_sym[s] for s in metal_symbols if s in metal_by_sym]
    rub_metal_comps = [c for c in snapshot.comparisons if c.asset_group == "metals_rub" and c.basis_bps is not None]
    if metal_rows or rub_metal_comps:
        lines.append("\n<b>Металлы и сырьё · Спот реалтайм (OANDA/TVC) / COMEX / SHFE / XAUT:</b>")
        for q in metal_rows[:9]:
            chg = f" ({_fmt_pct(q.change_pct)})" if q.change_pct is not None else ""
            extra_parts: list[str] = []
            if q.vwap is not None and q.vwap > 0:
                extra_parts.append(f"VWAP {_fmt_price(q.vwap)}")
            if q.orderbook is not None:
                extra_parts.append(f"OBI {signed_float(q.orderbook.obi_top5, 2)}")
            if q.tape is not None:
                extra_parts.append(f"покупки {q.tape.buy_ratio_pct:.0f}%")
            extra = f" · {' · '.join(extra_parts)}" if extra_parts else ""
            lines.append(f"• <b>{html.escape(q.label_ru)}</b>: {_fmt_price(q.price)}{html.escape(chg)}{html.escape(extra)}")
        for mc in rub_metal_comps[:3]:
            z_txt = ""
            if mc.basis_zscore is not None and mc.median_basis_bps is not None:
                z_txt = f", норма {_fmt_bps(mc.median_basis_bps)}, Z={signed_float(mc.basis_zscore, 1)}"
            lines.append(
                f"• <b>Синтетика {html.escape(mc.local_ticker)}</b>: {_fmt_price(mc.local_price)} ₽ "
                f"vs {html.escape(mc.external_symbol)} {_fmt_price(mc.external_price)} ₽ "
                f"(Δ <b>{_fmt_bps(mc.basis_bps or 0.0)}</b>{html.escape(z_txt)})"
            )

    # 3. US Close / Pre / Post vs Neo / MOEX
    us_comps = [c for c in snapshot.comparisons if c.asset_group == "us_equity" and c.basis_bps is not None]
    us_comps.sort(key=lambda c: abs(c.basis_zscore if c.basis_zscore is not None else (c.basis_bps or 0.0)), reverse=True)
    if us_comps:
        lines.append("\n<b>США (Close / Pre / Post) vs Neo / MOEX (топ расхождений):</b>")
        for c in us_comps[:6]:
            anc = _fmt_price(c.anchor_price) if c.anchor_price is not None else _fmt_price(c.external_price)
            norm_txt = ""
            if c.basis_zscore is not None and c.median_basis_bps is not None:
                norm_txt = f", норма {_fmt_bps(c.median_basis_bps)}, Z={signed_float(c.basis_zscore, 1)}"
            vwap_txt = f" · VWAP {_fmt_price(c.vwap)}" if c.vwap is not None and c.vwap > 0 else ""
            lines.append(
                f"• <b>{html.escape(c.local_ticker)}</b>: {_fmt_price(c.local_price)} vs {html.escape(c.anchor_label)} {anc} "
                f"(Δ <b>{_fmt_bps(c.basis_bps or 0.0)}</b>{html.escape(norm_txt)}){html.escape(vwap_txt)}"
            )

    # 4. Top Signals
    if snapshot.signals:
        lines.append("\n<b>🎯 Сигналы возврата к якорю и Lead-Lag:</b>")
        for s in snapshot.signals[:5]:
            icon = "🟢" if s.signal_type.endswith("_long") else "🔴"
            lines.append(f"• {icon} <b>{html.escape(s.ticker)}</b> — {html.escape(s.reason_ru)}")

    return "\n".join(lines)


def format_metals_global_anchors_html(quotes: Sequence[ExternalVenueQuote]) -> str:
    """Compact global anchor block appended to /metals (real-time OANDA/TVC spot first)."""
    order = (
        "OANDA:XAUUSD",
        "OANDA:XAGUSD",
        "TVC:PLATINUM",
        "TVC:PALLADIUM",
        "COMEX:GC1!",
        "COMEX:SI1!",
        "SHFE:AU1!",
        "SHFE:AG1!",
        "XAUT-USDT",
    )
    by_sym = {q.symbol: q for q in quotes if q.symbol in order}
    selected = [by_sym[s] for s in order if s in by_sym][:7]
    if not selected:
        return ""
    lines = ["\n<b>🌏 Внешние якоря (спот реалтайм OANDA/TVC · COMEX · SHFE · XAUT):</b>"]
    for q in selected:
        chg = f" ({_fmt_pct(q.change_pct)})" if q.change_pct is not None else ""
        bits: list[str] = [f"{_fmt_price(q.price)}{chg}"]
        if q.vwap is not None and q.vwap > 0:
            bits.append(f"VWAP {_fmt_price(q.vwap)}")
        if q.orderbook is not None:
            bits.append(f"OBI {signed_float(q.orderbook.obi_top5, 2)}")
        if q.tape is not None:
            bits.append(f"покупки {q.tape.buy_ratio_pct:.0f}%")
        lines.append(f"• <b>{html.escape(q.label_ru)}</b>: {' · '.join(html.escape(b) for b in bits)}")
    return "\n".join(lines)


_MSK_TZ = ZoneInfo("Europe/Moscow")
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
_TOKYO_TZ = ZoneInfo("Asia/Tokyo")
_LONDON_TZ = ZoneInfo("Europe/London")
_BERLIN_TZ = ZoneInfo("Europe/Berlin")
_HK_TZ = ZoneInfo("Asia/Hong_Kong")

GLOBAL_CROSS_MARKET_TRUTH_RULE_RU = (
    "ГЛОБАЛЬНЫЕ ПРАВИЛА ТОЧНОСТИ ДАННЫХ, ЧАСОВЫХ ПОЯСОВ И ЗАПРЕТА ГАЛЛЮЦИНАЦИЙ:\n"
    "1. ЗАПРЕТ НА ЛОЖНЫЙ АРБИТРАЖ И СРАВНЕНИЕ ЗАКРЫТЫХ/ВЧЕРАШНИХ СЕССИЙ: всегда проверяй статус "
    "каждой площадки ([LIVE], [24/7 перп], [ЗАКРЫТО], [ВЫХОДНОЙ], [ПРАЗДНИК], [УСТАРЕЛО]), день недели и время МСК. "
    "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО сравнивать текущую цену MOEX (в том числе в утреннюю, вечернюю или выходную сессию) "
    "с закрытой/вчерашней ценой США, Азии или Европы и называть разницу «арбитражем», «перекосом» или «раскорреляцией». "
    "Цена закрытой биржи — только исторический ориентир прошлого закрытия. "
    "24/7 крипто-перпы (OKX, Hyperliquid) и торги выходного дня имеют собственный базис и пониженную ликвидность — "
    "это не безрисковый арбитраж к официальному закрытию.\n"
    "2. РАЗЛИЧЕНИЕ ВАЛЮТ, ЕДИНИЦ И КОНТРАКТОВ: запрещено напрямую сравнивать цены в разных валютах и единицах "
    "(SHFE юань/г, INE юань/барр., TOCOM иена/г, MOEX ₽ vs $) и разные сроки экспирации фьючерсов как ценовой спред.\n"
    "3. ЗАПРЕТ НА ВЫДУМЫВАНИЕ И ДОМЫСЛЫ: опирайся ТОЛЬКО на факты, котировки, даты, OI, дельту и новости из переданного контекста. "
    "Если площадка закрыта, данные устарели или чего-то нет в контексте — прямо укажи это («биржа закрыта» / «данных нет»). "
    "НИКОГДА не сочиняй цифры, спреды, причины, новости или события.\n"
    "4. РАЗНЫЕ БАЗЫ СУТОЧНЫХ % И ТЕКУЩИЙ ИМПУЛЬС: суточные проценты разных площадок считаются от РАЗНЫХ точек отсчёта "
    "(OKX = скользящие 24ч, Hyperliquid = 00:00 UTC, COMEX/NYMEX = US settlement, MOEX = закрытие 23:50 МСК). "
    "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО вычитать суточные % разных бирж и называть разницу «раскорреляцией» или «перекосом». "
    "Не путай отрицательный суточный/24ч % с текущим внутридневным движением: если импульс за 5м/30м/60м или живая дельта "
    "ленты положительные, прямо говори, что актив сейчас растёт/отскакивает внутри дня на фоне отрицательной суточной базы.\n"
    "5. ПРОШЛЫЕ АЛЕРТЫ СИСТЕМЫ НЕ ЯВЛЯЮТСЯ ТЕКУЩИМ СИГНАЛОМ: любые записи в блоке «Последние алерты системы» "
    "(включая global_metal_anchor_divergence_*) — это исторические факты на момент срабатывания. "
    "Если прошло больше 15 минут или текущий импульс Δ5м/Δ30м/Δ60м либо живая дельта ленты уже идут в другую сторону, "
    "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО писать «расхождение всё ещё актуально», «сохраняется рассинхрон» или «MOEX неизбежно откатит»."
)


def classify_external_quote_session_ru(
    quote: ExternalVenueQuote,
    now_utc: datetime | None = None,
    *,
    max_capture_age_seconds: int = 1800,
) -> tuple[bool, str]:
    """Return ``(is_live_comparable, status_tag_ru)`` for an external market quote."""
    ref = now_utc or datetime.now(tz=UTC)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=UTC)
    else:
        ref = ref.astimezone(UTC)

    cap_dt = parse_iso_utc(quote.captured_at)
    if cap_dt is not None and (ref - cap_dt).total_seconds() > max_capture_age_seconds:
        cap_msk = cap_dt.astimezone(_MSK_TZ).strftime("%d.%m %H:%M")
        return False, f"УСТАРЕЛО {cap_msk} МСК"

    venue = quote.venue.strip().upper()
    group = quote.asset_group.strip().lower()
    mode = quote.update_mode.strip().lower()

    if mode == "closed":
        return False, "ЗАКРЫТО · пред. цена"

    # 24/7 venues (crypto spot/perps and HIP-3 / OKX commodity & equity perps)
    if venue in {"OKX", "HYPERLIQUID", "BINANCE", "BINANCE_TV", "OKX_TV"}:
        if group == "crypto":
            return True, "LIVE 24/7"
        if ref.astimezone(NY_TZ).weekday() >= 5:
            return True, "24/7 перп · выходной"
        return True, "24/7 перп"

    if mode == "open":
        return True, "LIVE"

    # US cash equities
    if group == "us_equity" or venue in {"NASDAQ", "NYSE", "AMEX", "FINNHUB"}:
        ny = ref.astimezone(NY_TZ)
        if ny.weekday() >= 5:
            return False, "ВЫХОДНОЙ США · пред. close"
        if is_us_market_holiday(ny.date()):
            return False, "ПРАЗДНИК США · пред. close"
        ny_mins = ny.hour * 60 + ny.minute
        if 9 * 60 + 30 <= ny_mins < 16 * 60:
            reg_dt = parse_iso_utc(quote.regular_time)
            if reg_dt is not None and reg_dt.astimezone(NY_TZ).date() < ny.date():
                return False, "ЗАКРЫТО США · вчерашний close"
            return True, "LIVE США основная"
        if 4 * 60 <= ny_mins < 9 * 60 + 30:
            if venue == "FINNHUB":
                return True, "LIVE США премаркет"
            if quote.premarket_price and quote.premarket_price > 0:
                if quote.premarket_time and not is_us_premarket_quote_fresh(quote, ref):
                    return False, "ЗАКРЫТО США · вчерашний close"
                return True, "LIVE США премаркет"
            return False, "ЗАКРЫТО США · вчерашний close"
        if 16 * 60 <= ny_mins < 20 * 60:
            if venue == "FINNHUB":
                return True, "LIVE США постмаркет"
            if quote.postmarket_price and quote.postmarket_price > 0:
                post_dt = parse_iso_utc(quote.postmarket_time)
                if post_dt is not None and post_dt.astimezone(NY_TZ).date() < ny.date():
                    return False, "ЗАКРЫТО США · вчерашний close"
                return True, "LIVE США постмаркет"
            return False, "ЗАКРЫТО США · close"
        return False, "ЗАКРЫТО США · вчерашний close"

    # US Globex futures (COMEX / NYMEX / CME / CBOT)
    if venue in {"COMEX", "NYMEX", "CME", "CBOT"}:
        ny = ref.astimezone(NY_TZ)
        wd = ny.weekday()
        ny_mins = ny.hour * 60 + ny.minute
        if wd == 5 or (wd == 4 and ny_mins >= 17 * 60) or (wd == 6 and ny_mins < 18 * 60):
            return False, "ВЫХОДНОЙ · пред. close"
        if (ny.month == 12 and ny.day == 25) or (ny.month == 1 and ny.day == 1):
            return False, "ПРАЗДНИК США · пред. close"
        if 17 * 60 <= ny_mins < 18 * 60:
            return False, "ПЕРЕРЫВ CME · пред. цена"
        return True, "LIVE"

    # China futures (SHFE / INE)
    if venue in {"SHFE", "INE"}:
        cn = ref.astimezone(_SHANGHAI_TZ)
        wd = cn.weekday()
        mins = cn.hour * 60 + cn.minute
        night_open = (wd in {1, 2, 3, 4, 5} and mins < 2 * 60 + 30) or (
            wd < 5 and mins >= 21 * 60
        )
        day_open = wd < 5 and (
            (9 * 60 <= mins < 11 * 60 + 30) or (13 * 60 + 30 <= mins < 15 * 60)
        )
        if day_open or night_open:
            return True, "LIVE Китай"
        if wd == 6 or (wd == 5 and mins >= 2 * 60 + 30):
            return False, "ВЫХОДНОЙ Китай · пред. close"
        return False, "ЗАКРЫТО Китай · пред. close"

    # Japan (TOCOM / OSE / TSE)
    if venue in {"TOCOM", "OSE", "TSE"}:
        jp = ref.astimezone(_TOKYO_TZ)
        wd = jp.weekday()
        mins = jp.hour * 60 + jp.minute
        if venue == "TSE":
            is_open = wd < 5 and (
                (9 * 60 <= mins < 11 * 60 + 30) or (12 * 60 + 30 <= mins < 15 * 60 + 30)
            )
            weekend_closed = wd >= 5
        else:
            is_open = (
                (wd < 5 and ((8 * 60 + 45 <= mins < 15 * 60 + 15) or mins >= 16 * 60 + 30))
                or (wd in {1, 2, 3, 4, 5} and mins < 6 * 60)
            )
            weekend_closed = wd == 6 or (wd == 5 and mins >= 6 * 60)
        if is_open:
            return True, "LIVE Япония"
        if weekend_closed:
            return False, "ВЫХОДНОЙ Япония · пред. close"
        return False, "ЗАКРЫТО Япония · пред. close"

    # Europe (ICEEUR / ICE / LME / XETR / LSE)
    if venue in {"ICEEUR", "ICE", "LME", "XETR", "LSE"}:
        if venue == "XETR":
            de = ref.astimezone(_BERLIN_TZ)
            wd = de.weekday()
            mins = de.hour * 60 + de.minute
            if wd < 5 and 9 * 60 <= mins < 17 * 60 + 30:
                return True, "LIVE Европа"
            return (False, "ВЫХОДНОЙ Европа · пред. close") if wd >= 5 else (
                False,
                "ЗАКРЫТО Европа · пред. close",
            )
        uk = ref.astimezone(_LONDON_TZ)
        wd = uk.weekday()
        mins = uk.hour * 60 + uk.minute
        if venue in {"ICEEUR", "ICE"}:
            is_open = (wd < 5 and 1 * 60 <= mins < 23 * 60) or (wd == 6 and mins >= 23 * 60)
            weekend_closed = wd == 5 or (wd == 4 and mins >= 23 * 60) or (wd == 6 and mins < 23 * 60)
        elif venue == "LME":
            is_open = wd < 5 and 1 * 60 <= mins < 19 * 60
            weekend_closed = wd >= 5
        else:  # LSE
            is_open = wd < 5 and 8 * 60 <= mins < 16 * 60 + 30
            weekend_closed = wd >= 5
        if is_open:
            return True, "LIVE Европа"
        return (False, "ВЫХОДНОЙ Европа · пред. close") if weekend_closed else (
            False,
            "ЗАКРЫТО Европа · пред. close",
        )

    # Hong Kong (HKEX)
    if venue == "HKEX":
        hk = ref.astimezone(_HK_TZ)
        wd = hk.weekday()
        mins = hk.hour * 60 + hk.minute
        is_open = (
            wd < 5
            and (
                (9 * 60 + 30 <= mins < 12 * 60)
                or (13 * 60 <= mins < 16 * 60)
                or mins >= 17 * 60 + 15
            )
        ) or (wd in {1, 2, 3, 4, 5} and mins < 3 * 60)
        if is_open:
            return True, "LIVE Гонконг"
        weekend_closed = wd == 6 or (wd == 5 and mins >= 3 * 60)
        return (False, "ВЫХОДНОЙ Гонконг · пред. close") if weekend_closed else (
            False,
            "ЗАКРЫТО Гонконг · пред. close",
        )

    # 24/5 FX / CFDs
    if venue in {"OANDA", "TVC", "CTRADER"}:
        ny = ref.astimezone(NY_TZ)
        wd = ny.weekday()
        ny_mins = ny.hour * 60 + ny.minute
        if wd == 5 or (wd == 4 and ny_mins >= 17 * 60) or (wd == 6 and ny_mins < 17 * 60):
            return False, "ВЫХОДНОЙ · пред. close"
        return True, "LIVE"

    if ref.weekday() >= 5:
        return False, "ВЫХОДНОЙ · пред. цена"
    return True, "LIVE"


def _compact_session_badge_suffix(is_live: bool, session_tag: str) -> str:
    if is_live:
        if "24/7 перп" in session_tag:
            return " [24/7]"
        return ""
    if "УСТАРЕЛО" in session_tag:
        return " [устарело]"
    if "ВЫХОДНОЙ" in session_tag:
        return " [выходной]"
    return " [закрыто]"

_CENTER_CONFIG: dict[str, tuple[str, tuple[str, ...]]] = {
    "ASIA": (
        "Азия (Китай SHFE/INE · Япония TOCOM/OSE · 24/7 OKX/Hyperliquid)",
        (
            "SHFE",
            "INE",
            "TOCOM",
            "OSE",
            "OKX",
            "HYPERLIQUID",
            "OSTIUM",
            "CTRADER",
            "OANDA",
            "TVC",
            "COMEX",
            "NYMEX",
            "ICEEUR",
            "ICE",
            "LME",
        ),
    ),
    "EUROPE": (
        "Европа / Лондон (ICE · LME · Hyperliquid · Ostium · SHFE)",
        (
            "ICEEUR",
            "ICE",
            "LME",
            "HYPERLIQUID",
            "OSTIUM",
            "CTRADER",
            "SHFE",
            "INE",
            "OKX",
            "OANDA",
            "TVC",
            "COMEX",
            "NYMEX",
            "TOCOM",
            "OSE",
        ),
    ),
    "US": (
        "США (COMEX · NYMEX · CME · Finnhub · Hyperliquid · OKX)",
        (
            "COMEX",
            "NYMEX",
            "CME",
            "FINNHUB",
            "HYPERLIQUID",
            "OKX",
            "ICEEUR",
            "ICE",
            "CTRADER",
            "OSTIUM",
            "OANDA",
            "TVC",
            "SHFE",
            "INE",
            "TOCOM",
            "LME",
            "OSE",
        ),
    ),
}


def resolve_active_global_center_ru(
    now_utc: datetime | None = None,
) -> tuple[str, str, tuple[str, ...]]:
    """Return ``(center_code, center_label_ru, venue_priority)`` for the current MSK hour."""
    ref = now_utc or datetime.now(tz=UTC)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=UTC)
    msk = ref.astimezone(_MSK_TZ)
    mins = msk.hour * 60 + msk.minute
    if mins < 10 * 60:
        code = "ASIA"
    elif mins < 15 * 60 + 30:
        code = "EUROPE"
    else:
        code = "US"
    label_ru, priority = _CENTER_CONFIG[code]
    return code, label_ru, priority


def _fmt_compact_num(val: float, *, signed: bool = False) -> str:
    av = abs(val)
    if av >= 1_000_000_000:
        return f"{val / 1_000_000_000:+.2f}B" if signed else f"{val / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{val / 1_000_000:+.1f}M" if signed else f"{val / 1_000_000:.1f}M"
    if av >= 1_000:
        return f"{val / 1_000:+.1f}k" if signed else f"{val / 1_000:.1f}k"
    return f"{val:+.0f}" if signed else f"{val:.0f}"


def _format_oi_part(q: ExternalVenueQuote, *, include_usd: bool = True) -> str:
    if q.open_interest_contracts is not None and q.open_interest_contracts > 0:
        oi_s = f"OI {_fmt_compact_num(q.open_interest_contracts)}"
        if q.open_interest_delta is not None and abs(q.open_interest_delta) >= 1:
            oi_s += f" (Δ{_fmt_compact_num(q.open_interest_delta, signed=True)})"
        return oi_s
    if include_usd and q.open_interest_usd is not None and q.open_interest_usd > 0:
        oi_s = f"OI ${_fmt_compact_num(q.open_interest_usd)}"
        if q.open_interest_delta is not None and abs(q.open_interest_delta) >= 1000:
            oi_s += f" (Δ${_fmt_compact_num(q.open_interest_delta, signed=True)})"
        return oi_s
    return ""


def format_global_venue_context_for_copilot(
    quotes: Sequence[ExternalVenueQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    ticker: str = "",
    now_utc: datetime | None = None,
) -> str:
    """Compact context string (<= 1400 chars) for AI Copilot /ask and signal replies."""
    if not quotes:
        return ""
    center_code, center_label, venue_prio_tuple = resolve_active_global_center_ru(now_utc)
    venue_prio = {v: i for i, v in enumerate(venue_prio_tuple)}

    target_clean, target_root = _normalize_signal_root(ticker)
    mapped_root = _EXT_VENUE_ROOT_ALIASES.get(
        target_clean, _EXT_VENUE_ROOT_ALIASES.get(target_root, target_root)
    )
    match_keys = {target_clean, target_root, mapped_root}
    match_keys.discard("")

    matched = (
        [
            q
            for q in quotes
            if q.price > 0
            and (
                any(lt.strip().upper() in match_keys for lt in q.local_tickers)
                or (target_clean and target_clean in q.symbol.upper())
            )
        ]
        if target_clean
        else []
    )
    if matched:
        matched.sort(key=lambda q: (venue_prio.get(q.venue.upper(), 99), 0 if q.open_interest_contracts or q.open_interest_usd else 1))
        chosen = matched[:6]
    else:
        default_syms = (
            {
                "SHFE:AU1!",
                "SHFE:AG1!",
                "TOCOM:TGD1!",
                "XAU-USDT-SWAP",
                "XAG-USDT-SWAP",
                "ICEEUR:BRN1!",
                "COMEX:GC1!",
                "NYMEX:NG1!",
                "BTC-USDT-SWAP",
            }
            if center_code == "ASIA"
            else {
                "ICEEUR:BRN1!",
                "LME:CA1!",
                "SHFE:AU1!",
                "COMEX:GC1!",
                "NYMEX:NG1!",
                "XAU-USDT-SWAP",
                "BTC-USDT-SWAP",
            }
        )
        chosen = sorted(
            [q for q in quotes if q.symbol in default_syms and q.price > 0],
            key=lambda q: venue_prio.get(q.venue.upper(), 99),
        )[:7]
    if not chosen:
        return ""

    parts: list[str] = [
        f"Ведущий мировой центр сейчас: {center_label}. "
        "Сырьевые фьючерсы MOEX следуют за ведущими зарубежными площадками; OI на MOEX вторичен.",
        "Мировые площадки ([LIVE]/[24/7] — торги идут; [ЗАКРЫТО]/[ВЫХОДНОЙ]/[УСТАРЕЛО] — пред. цена, НЕ арбитраж к MOEX; "
        "базы суточных % разные: 24ч ≠ сессия, не вычитать как раскорреляцию):",
    ]
    for q in chosen:
        is_live, session_tag = classify_external_quote_session_ru(q, now_utc)
        bits = [f"{q.venue} {q.symbol}={_fmt_price(q.price)} [{session_tag}]"]
        if q.change_pct is not None:
            pct_prefix = "24ч:" if q.venue.upper() in _PERP_24H_CHANGE_VENUES else "сессия:"
            bits.append(f"{pct_prefix}{_fmt_pct(q.change_pct)}")
        if q.postmarket_price:
            bits.append(f"Post={_fmt_price(q.postmarket_price)}")
        elif q.premarket_price:
            bits.append(f"Pre={_fmt_price(q.premarket_price)}")
        if q.vwap:
            bits.append(f"VWAP={_fmt_price(q.vwap)}")
        oi_bit = _format_oi_part(q)
        if oi_bit:
            bits.append(oi_bit)
        if q.volume_24h is not None and q.volume_24h > 0:
            vol_s = f"vol={_fmt_compact_num(q.volume_24h)}"
            if q.relative_volume_10d is not None and q.relative_volume_10d > 0:
                vol_s += f" ({q.relative_volume_10d:.2f}x 10д)"
            bits.append(vol_s)
        if q.orderbook is not None:
            bits.append(f"OBI={signed_float(q.orderbook.obi_top5, 2)}")
        if q.tape is not None:
            bits.append(f"покупки={q.tape.buy_ratio_pct:.0f}%")
            if abs(q.tape.net_delta_notional) >= 1:
                bits.append(f"дельта=${_fmt_compact_num(q.tape.net_delta_notional, signed=True)}")
        if q.funding_rate_bps is not None:
            bits.append(f"фанд={_fmt_bps(q.funding_rate_bps)}")
        if is_live and q.local_tickers:
            local_hit = lookup_local_price(q.local_tickers[0], moex_prices)
            if (
                local_hit is not None
                and not _is_expiring_moex_future(local_hit[0])
                and _is_comparable_usd_scale(local_hit[1], q.price)
                and q.venue not in {"SHFE", "INE", "TOCOM", "OSE"}
            ):
                bps = ((local_hit[1] - q.price) / q.price) * 10_000.0
                bits.append(f"MOEX {local_hit[0]} Δ={_fmt_bps(bps)}")
        parts.append("• " + " ".join(bits))

    text = "\n".join(parts)
    return truncate_multiline_ellipsis(text, 1400)


def _normalize_signal_root(ticker: str) -> tuple[str, str]:
    """Return ``(clean_upper_ticker, canonical_root)`` stripping board suffix and FORTS expiry."""
    clean = (ticker or "").strip().upper().split("_", maxsplit=1)[0]
    if not clean:
        return "", ""
    if _is_expiring_moex_future(clean):
        prefix = clean[:2]
        if prefix == "BM":
            return clean, "BR"
        return clean, prefix
    return clean, clean


def format_signal_global_context_ru(
    ticker: str,
    quotes: Sequence[ExternalVenueQuote],
    snapshot: CrossVenueSnapshot | None = None,
    *,
    now_utc: datetime | None = None,
) -> str:
    """Concise 1-line external venue context (``Мир: ...``) for live Telegram signal cards."""
    clean, root = _normalize_signal_root(ticker)
    if not clean:
        return ""
    comps = snapshot.comparisons if snapshot is not None else ()

    # 1. Synthetic ruble gold/silver futures (GL*, GLDRUBF, SLVRUBF)
    if root in {"GL", "GLDRUBF", "SLVRUBF"}:
        rub_comp = next(
            (
                c
                for c in comps
                if c.asset_group == "metals_rub"
                and (c.local_ticker.upper() == clean or c.local_ticker.upper().startswith(root))
            ),
            None,
        )
        if rub_comp is not None and rub_comp.basis_bps is not None:
            z_part = ""
            if rub_comp.basis_zscore is not None and rub_comp.median_basis_bps is not None:
                z_part = f" (норма {_fmt_bps(rub_comp.median_basis_bps)}, Z={signed_float(rub_comp.basis_zscore, 1)})"
            return (
                f"Мир: синтетика {rub_comp.external_symbol} {_fmt_price(rub_comp.external_price)} ₽ · "
                f"базис {_fmt_bps(rub_comp.basis_bps)}{z_part}"
            )

    def _matches_local(local_tickers: tuple[str, ...]) -> bool:
        for lt in local_tickers:
            lt_u = lt.upper()
            if lt_u in {clean, root}:
                return True
        return False

    # 2. Match OKX crypto first (gives richest orderbook/tape/funding context)
    okx_crypto = next(
        (q for q in quotes if q.venue == "OKX" and q.asset_group == "crypto" and _matches_local(q.local_tickers)),
        None,
    )
    if okx_crypto is not None:
        short_sym = okx_crypto.symbol.replace("-USDT-SWAP", "")
        bits = [f"OKX {short_sym} {_fmt_price(okx_crypto.price)}"]
        micro: list[str] = []
        if okx_crypto.tape is not None:
            micro.append(f"покупки {okx_crypto.tape.buy_ratio_pct:.0f}%")
        if okx_crypto.orderbook is not None:
            micro.append(f"OBI {signed_float(okx_crypto.orderbook.obi_top5, 2)}")
        if okx_crypto.funding_rate_bps is not None and abs(okx_crypto.funding_rate_bps) >= 0.5:
            micro.append(f"фунд {_fmt_bps(okx_crypto.funding_rate_bps)}")
        line = "Мир: " + " ".join(bits)
        if micro:
            line += f" ({', '.join(micro)})"
        comp = next(
            (
                c
                for c in comps
                if c.venue == "OKX"
                and c.external_symbol == okx_crypto.symbol
                and c.local_ticker.upper() == clean
                and c.basis_bps is not None
            ),
            None,
        )
        if comp is not None and comp.basis_bps is not None:
            z_part = ""
            if comp.basis_zscore is not None and comp.median_basis_bps is not None:
                z_part = f" (норма {_fmt_bps(comp.median_basis_bps)}, Z={signed_float(comp.basis_zscore, 1)})"
            line += f" · базис {_fmt_bps(comp.basis_bps)}{z_part}"
        return line

    # 3. Match US Neo / SP500F / QQQF
    us_q = next(
        (q for q in quotes if q.asset_group == "us_equity" and _matches_local(q.local_tickers)),
        None,
    )
    if us_q is not None:
        sym = us_q.symbol.split(":", maxsplit=1)[-1]
        comp = next(
            (c for c in comps if c.external_symbol == us_q.symbol and c.local_ticker.upper() == clean),
            None,
        )
        anc_label = comp.anchor_label if comp is not None else ("US Post" if us_q.postmarket_price else ("US Pre" if us_q.premarket_price else "US Close"))
        anc_px = comp.anchor_price if (comp is not None and comp.anchor_price) else us_q.price
        is_live, session_tag = classify_external_quote_session_ru(us_q, now_utc)
        line = f"Мир: {us_q.venue} {sym} {anc_label} {_fmt_price(anc_px)}"
        if not is_live:
            line += f" [{session_tag}]"
        elif comp is not None and comp.basis_bps is not None:
            z_part = ""
            if comp.basis_zscore is not None and comp.median_basis_bps is not None:
                z_part = f" (норма {_fmt_bps(comp.median_basis_bps)}, Z={signed_float(comp.basis_zscore, 1)})"
            line += f" · базис {_fmt_bps(comp.basis_bps)}{z_part}"
        return line

    # 4. Match Metals / Energy (COMEX/ICE/NYMEX + optional SHFE/XAUT)
    matched_me = [
        q
        for q in quotes
        if q.asset_group in {"metals", "energy"} and _matches_local(q.local_tickers)
    ]
    if matched_me:
        primary = next((q for q in matched_me if q.venue in {"COMEX", "ICE", "NYMEX"}), matched_me[0])
        is_live, session_tag = classify_external_quote_session_ru(primary, now_utc)
        chg_part = f" ({_fmt_pct(primary.change_pct)})" if primary.change_pct is not None else ""
        status_part = f" [{session_tag}]" if not is_live else ""
        parts = [
            f"{primary.venue} {primary.symbol.split(':', maxsplit=1)[-1]} "
            f"{_fmt_price(primary.price)}{chg_part}{status_part}"
        ]
        shfe = next((q for q in matched_me if q.venue == "SHFE" and q.change_pct is not None), None)
        if shfe is not None and shfe.change_pct is not None:
            parts.append(f"SHFE {_fmt_pct(shfe.change_pct)}")
        xaut = next((q for q in matched_me if q.symbol == "XAUT-USDT"), None)
        if xaut is not None:
            parts.append(f"XAUT {_fmt_price(xaut.price)}")
        return "Мир: " + " · ".join(parts)

    return ""


_EXT_VENUE_ROOT_ALIASES: dict[str, str] = {
    "GL": "GD",
    "GLDRUB": "GD",
    "GLDRUB_TOM": "GD",
    "GLDRUBTOM": "GD",
    "GOLD": "GD",
    "SLVRUB": "SV",
    "SLVRUB_TOM": "SV",
    "SLVRUBTOM": "SV",
    "SILV": "SV",
    "PLTRUB": "PT",
    "PLTRUB_TOM": "PT",
    "PLTRUBTOM": "PT",
    "PLT": "PT",
    "PLDRUB": "PD",
    "PLDRUB_TOM": "PD",
    "PLDRUBTOM": "PD",
    "PLD": "PD",
    "NR": "NG",
    "NATGAS": "NG",
    "BM": "BR",
    "BRM": "BR",
    "BRENT": "BR",
}

_EXT_SPOT_LABELS: dict[str, str] = {
    "OANDA:NATGASUSD": "спот HH",
    "OANDA:XAUUSD": "спот",
    "OANDA:XAGUSD": "спот",
    "OANDA:XCUUSD": "спот",
    "TVC:PLATINUM": "спот",
    "TVC:PALLADIUM": "спот",
    "TVC:UKOIL": "ICE Brent",
}

_EXT_DISPLAY_VENUE: dict[str, str] = {
    "BINANCE_TV": "Binance",
    "OKX_TV": "OKX",
    "HYPERLIQUID": "HL",
    "FINNHUB": "Finnhub",
    "CTRADER": "cTrader",
    "OSTIUM": "Ostium",
}

_EXT_OKX_COMM_LABELS: dict[str, str] = {
    "XAU-USDT-SWAP": "OKX XAU",
    "XAG-USDT-SWAP": "OKX XAG",
    "XAUT-USDT": "OKX XAUT",
    "CL-USDT-SWAP": "OKX CL",
    "NG-USDT-SWAP": "OKX NG",
    "XPT-USDT-SWAP": "OKX XPT",
    "XPD-USDT-SWAP": "OKX XPD",
    "XCU-USDT-SWAP": "OKX XCU",
}


def format_external_venues_badge_ru(
    ticker: str,
    quotes: Sequence[ExternalVenueQuote],
    *,
    local_price: float | None = None,
    now_utc: datetime | None = None,
) -> str:
    """Format up to 3 concise live external-venue quotes ordered by active global center."""
    clean, root = _normalize_signal_root(ticker)
    if not clean or not quotes:
        return ""
    clean_base = clean.split("_", maxsplit=1)[0].strip()
    mapped_root = _EXT_VENUE_ROOT_ALIASES.get(clean, _EXT_VENUE_ROOT_ALIASES.get(root, root))
    match_keys = {clean, clean_base, root, mapped_root}
    match_keys.discard("")

    def _matches(q: ExternalVenueQuote) -> bool:
        if q.price <= 0:
            return False
        return any(lt.strip().upper() in match_keys for lt in q.local_tickers)

    matched = [q for q in quotes if _matches(q)]
    if not matched:
        return ""

    seen_sym: set[tuple[str, str]] = set()
    unique: list[ExternalVenueQuote] = []
    for q in matched:
        k = (q.venue.upper(), q.symbol.upper())
        if k in seen_sym:
            continue
        seen_sym.add(k)
        unique.append(q)

    # Crypto: OKX (with funding + optional same-scale basis) then Binance
    crypto_quotes = [q for q in unique if q.asset_group == "crypto"]
    if crypto_quotes:
        ordered = sorted(
            crypto_quotes,
            key=lambda q: {"OKX": 0, "BINANCE_TV": 1, "OKX_TV": 2}.get(q.venue.upper(), 9),
        )
        parts: list[str] = []
        used_labels: set[str] = set()
        for q in ordered:
            v_lbl = _EXT_DISPLAY_VENUE.get(q.venue.upper(), q.venue)
            if v_lbl in used_labels:
                continue
            used_labels.add(v_lbl)
            extras: list[str] = []
            if q.change_pct is not None:
                extras.append(_fmt_pct(q.change_pct))
            if q.venue.upper() == "OKX" and q.funding_rate_bps is not None:
                extras.append(f"фанд. {signed_float(q.funding_rate_bps, 1)} б.п.")
            if (
                q.venue.upper() == "OKX"
                and local_price is not None
                and local_price > 0
                and q.price > 0
                and abs(local_price - q.price) / q.price <= 0.20
            ):
                basis_bps = (local_price - q.price) / q.price * 10_000.0
                extras.append(f"базис {_fmt_bps(basis_bps)}")
            suffix = f" ({', '.join(extras)})" if extras else ""
            parts.append(f"{v_lbl} {_fmt_price(q.price)}{suffix}")
            if len(parts) >= 2:
                break
        return f"🌍 Площадки: {' · '.join(parts)}" if parts else ""

    # Commodities (energy / metals): order by active global economic center (Asia -> Europe -> US)
    comm_quotes = [q for q in unique if q.asset_group in {"metals", "energy"}]
    if comm_quotes:
        _center_code, _center_label, prio_tuple = resolve_active_global_center_ru(now_utc)
        priority = {v: i for i, v in enumerate(prio_tuple)}
        ordered = sorted(
            comm_quotes,
            key=lambda q: (
                priority.get(q.venue.upper(), 99),
                0 if q.symbol.endswith("-SWAP") else 1,
                0 if (q.open_interest_contracts or q.open_interest_usd) else 1,
            ),
        )
        parts = []
        seen_cats: set[str] = set()
        for q in ordered:
            sym_short = q.symbol.split(":", maxsplit=1)[-1]
            is_spot = q.venue.upper() in {"OANDA", "TVC"}
            cat_key = f"spot:{sym_short}" if is_spot else f"fut:{q.venue.upper()}"
            if cat_key in seen_cats:
                continue
            if is_spot and any(k.startswith("spot:") for k in seen_cats):
                continue
            seen_cats.add(cat_key)
            if is_spot and q.symbol in _EXT_SPOT_LABELS:
                lbl = _EXT_SPOT_LABELS[q.symbol]
            elif q.venue.upper() in {"ICE", "ICEEUR"} and q.symbol in {"TVC:UKOIL", "ICEEUR:BRN1!"}:
                lbl = "ICE Brent"
            elif q.venue.upper() == "OKX" and q.symbol in _EXT_OKX_COMM_LABELS:
                lbl = _EXT_OKX_COMM_LABELS[q.symbol]
            elif q.venue.upper() == "HYPERLIQUID":
                lbl = f"HL {q.symbol.split(':', maxsplit=1)[-1]}"
            elif q.venue.upper() == "INE" and q.symbol == "INE:SC1!":
                lbl = "INE SC"
            elif q.venue.upper() == "OSTIUM":
                lbl = f"Ostium {q.symbol.split('/', maxsplit=1)[0]}"
            elif q.venue.upper() == "CTRADER":
                lbl = f"cTrader {q.symbol}"
            else:
                lbl = f"{q.venue} {sym_short}"
            extras = []
            if q.change_pct is not None:
                extras.append(_fmt_pct(q.change_pct))
            oi_bit = _format_oi_part(q)
            if oi_bit:
                extras.append(oi_bit)
            if q.venue.upper() == "OKX" and q.tape is not None:
                extras.append(f"покупки {q.tape.buy_ratio_pct:.0f}%")
            suffix = f" ({', '.join(extras)})" if extras else ""
            is_live, session_tag = classify_external_quote_session_ru(q, now_utc)
            state_suf = _compact_session_badge_suffix(is_live, session_tag)
            parts.append(f"{lbl} {_fmt_price(q.price)}{suffix}{state_suf}")
            if len(parts) >= 3:
                break
        return f"🌍 Площадки: {' · '.join(parts)}" if parts else ""

    # US equities / indices: Finnhub / NASDAQ / AMEX / Hyperliquid / OKX / CME
    us_quotes = [q for q in unique if q.asset_group in {"us_equity", "index"}]
    if us_quotes:
        ordered = sorted(
            us_quotes,
            key=lambda q: {
                "FINNHUB": 0,
                "NASDAQ": 1,
                "NYSE": 1,
                "AMEX": 2,
                "HYPERLIQUID": 3,
                "OKX": 4,
                "CME": 5,
            }.get(q.venue.upper(), 9),
        )
        parts = []
        for q in ordered:
            sym_short = q.symbol.split(":", maxsplit=1)[-1].replace("-USDT-SWAP", "")
            px = q.premarket_price or q.postmarket_price or q.price
            if px <= 0:
                continue
            v_lbl = _EXT_DISPLAY_VENUE.get(q.venue.upper(), q.venue)
            chg_part = f" ({_fmt_pct(q.change_pct)})" if q.change_pct is not None else ""
            is_live, session_tag = classify_external_quote_session_ru(q, now_utc)
            state_suf = _compact_session_badge_suffix(is_live, session_tag)
            parts.append(f"{v_lbl} {sym_short} {_fmt_price(px)}{chg_part}{state_suf}")
            if len(parts) >= 2:
                break
        return f"🌍 Площадки: {' · '.join(parts)}" if parts else ""

    return ""

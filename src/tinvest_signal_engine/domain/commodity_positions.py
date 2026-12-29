"""Comparable position changes within a named source, market and trader group."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from datetime import date


DIGEST_VERSION = "commodity_positions_v1"
WEEKLY_CATEGORIES = ("managed_money", "producers_merchants", "swap_dealers", "other_reportables", "nonreportable")


@dataclass(frozen=True)
class TraderPositionChange:
    category: str
    longs: int
    shorts: int
    previous_longs: int
    previous_shorts: int
    spreading: int = 0
    previous_spreading: int = 0

    def __post_init__(self) -> None:
        if self.category not in WEEKLY_CATEGORIES:
            raise ValueError("unknown trader category")
        values = (self.longs, self.shorts, self.previous_longs, self.previous_shorts,
                  self.spreading, self.previous_spreading)
        if any(type(x) is not int or not 0 <= x < 2**63 for x in values):
            raise ValueError("position quantities must be non-negative integers")

    @property
    def net(self) -> int:
        return self.longs - self.shorts

    @property
    def net_change(self) -> int:
        return self.net - (self.previous_longs - self.previous_shorts)

    @property
    def preference(self) -> str:
        previous = self.previous_longs - self.previous_shorts
        if self.net == previous:
            return "unchanged"
        if previous <= 0 < self.net:
            return "flip_long"
        if previous >= 0 > self.net:
            return "flip_short"
        if self.net > 0:
            return "long_strengthens" if self.net_change > 0 else "long_weakens"
        if self.net < 0:
            return "short_strengthens" if self.net_change < 0 else "short_weakens"
        return "flat"


@dataclass(frozen=True)
class MarketPositionComparison:
    source: str
    market_id: str
    commodity: str
    trading_day: date
    previous_day: date
    open_interest: int
    previous_open_interest: int
    groups: tuple[TraderPositionChange, ...]
    source_url: str
    source_sha256: str

    def __post_init__(self) -> None:
        if self.source not in {"CFTC", "ICE"} or not self.market_id:
            raise ValueError("unknown weekly position source")
        if self.previous_day >= self.trading_day:
            raise ValueError("weekly comparison requires an earlier report")
        if {x.category for x in self.groups} != set(WEEKLY_CATEGORIES) or len(self.groups) != 5:
            raise ValueError("all five trader categories are required")
        for previous in (False, True):
            oi = self.previous_open_interest if previous else self.open_interest
            if type(oi) is not int or oi <= 0:
                raise ValueError("weekly open interest must be positive")
            longs = sum((g.previous_longs + g.previous_spreading) if previous else (g.longs + g.spreading)
                        for g in self.groups)
            shorts = sum((g.previous_shorts + g.previous_spreading) if previous else (g.shorts + g.spreading)
                         for g in self.groups)
            if longs != oi or shorts != oi:
                raise ValueError("weekly totals including spreading do not reconcile with open interest")


@dataclass(frozen=True)
class PositionContext:
    markets: tuple[MarketPositionComparison, ...] = ()
    unavailable_sources: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        keys = [(x.source, x.market_id) for x in self.markets]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate position market")


_MOEX_FUT_MONTH_CODES = frozenset("FGHJKMNQUVXZ")

_TICKER_TO_COMMODITY: dict[str, tuple[str, str]] = {
    "NG": ("natural_gas", ""),
    "NR": ("natural_gas", ""),
    "NATGAS": ("natural_gas", ""),
    "GD": ("gold", "au"),
    "GL": ("gold", "au"),
    "GOLD": ("gold", "au"),
    "GLDRUB": ("gold", "au"),
    "GLDRUBF": ("gold", "au"),
    "GLDRUB_TOM": ("gold", "au"),
    "SV": ("silver", "ag"),
    "SILV": ("silver", "ag"),
    "SILVER": ("silver", "ag"),
    "SLVRUB": ("silver", "ag"),
    "SLVRUBF": ("silver", "ag"),
    "SLVRUB_TOM": ("silver", "ag"),
    "PT": ("platinum", ""),
    "PLT": ("platinum", ""),
    "PLATINUM": ("platinum", ""),
    "PLTRUB": ("platinum", ""),
    "PLTRUBF": ("platinum", ""),
    "PLTRUB_TOM": ("platinum", ""),
    "PD": ("palladium", ""),
    "PLD": ("palladium", ""),
    "PALLADIUM": ("palladium", ""),
    "PLDRUB": ("palladium", ""),
    "PLDRUBF": ("palladium", ""),
    "PLDRUB_TOM": ("palladium", ""),
    "CE": ("copper", ""),
    "COPPER": ("copper", ""),
    "BR": ("brent", ""),
    "BM": ("brent", ""),
    "BRM": ("brent", ""),
    "BRENT": ("brent", ""),
    "CL": ("wti", ""),
    "WTI": ("wti", ""),
    "W4": ("wheat_srw", ""),
    "WHEAT": ("wheat_srw", ""),
}

_WEEKLY_COMMODITY_LABELS_RU: dict[str, tuple[str, str]] = {
    "gold": ("CFTC COMEX", "золото"),
    "silver": ("CFTC COMEX", "серебро"),
    "platinum": ("CFTC NYMEX", "платина"),
    "palladium": ("CFTC NYMEX", "палладий"),
    "copper": ("CFTC COMEX", "медь"),
    "wti": ("CFTC NYMEX", "WTI"),
    "natural_gas": ("CFTC NYMEX", "газ"),
    "wheat_srw": ("CFTC CBOT", "пшеница"),
    "brent": ("ICE", "Brent"),
}


def _resolve_commodity_for_ticker(ticker: str) -> tuple[str, str] | None:
    clean = (ticker or "").strip().upper()
    if not clean:
        return None
    if clean in _TICKER_TO_COMMODITY:
        return _TICKER_TO_COMMODITY[clean]
    base = clean.split("_", maxsplit=1)[0].strip()
    if base in _TICKER_TO_COMMODITY:
        return _TICKER_TO_COMMODITY[base]
    if len(base) == 4 and base[2] in _MOEX_FUT_MONTH_CODES and base[3].isdigit():
        return _TICKER_TO_COMMODITY.get(base[:2])
    return None


def _fmt_k(value: int) -> str:
    if abs(value) >= 1_000:
        return f"{value / 1_000:+.1f}k"
    return f"{value:+d}"


def _fmt_short_date(raw: object) -> str:
    text = str(raw or "").strip()
    parts = text.split("-")
    if len(parts) == 3:
        return f"{parts[2][:2]}.{parts[1]}"
    return text


def _alignment_tag_ru(net_val: int, net_chg: int, signal_direction: str) -> str:
    d = (signal_direction or "").strip().lower()
    if d not in {"long", "short"}:
        return ""
    is_long = d == "long"
    if is_long:
        if net_val > 0:
            return "фонды сокращают лонг" if net_chg < 0 else "по фондам"
        if net_val < 0:
            return "фонды сокращают шорт" if net_chg > 0 else "против фондов"
    else:
        if net_val < 0:
            return "фонды сокращают шорт" if net_chg > 0 else "по фондам"
        if net_val > 0:
            return "фонды сокращают лонг" if net_chg < 0 else "против фондов"
    return ""


def format_global_commodity_positioning_badge_ru(
    ticker: str,
    snapshot_payload: Mapping[str, Any] | None,
    *,
    signal_direction: str = "",
) -> str:
    """Format concise 1-line CFTC/ICE/SHFE positioning badge for a commodity ticker."""
    if not isinstance(snapshot_payload, Mapping):
        return ""
    resolved = _resolve_commodity_for_ticker(ticker)
    if resolved is None:
        return ""
    weekly_key, shfe_code = resolved
    parts: list[str] = []

    if shfe_code:
        products = snapshot_payload.get("products")
        if isinstance(products, list):
            for prod in products:
                if not isinstance(prod, Mapping) or prod.get("product") != shfe_code:
                    continue
                groups = prod.get("groups")
                if not isinstance(groups, list):
                    continue
                row = next(
                    (g for g in groups if isinstance(g, Mapping) and g.get("category") == "broker_clients"),
                    None,
                )
                if row is None:
                    continue
                try:
                    longs = int(row.get("longs") or 0)
                    shorts = int(row.get("shorts") or 0)
                    prev_l = int(row.get("previous_longs") or 0)
                    prev_s = int(row.get("previous_shorts") or 0)
                except (TypeError, ValueError):
                    continue
                net_val = longs - shorts
                net_chg = net_val - (prev_l - prev_s)
                td = _fmt_short_date(snapshot_payload.get("trading_day"))
                date_lbl = f" ({td})" if td else ""
                parts.append(f"SHFE{date_lbl}: нетто {_fmt_k(net_val)} (Δ{_fmt_k(net_chg)})")
                break

    weekly_markets = snapshot_payload.get("weekly_markets")
    if isinstance(weekly_markets, list):
        target_key = weekly_key
        match = next(
            (m for m in weekly_markets if isinstance(m, Mapping) and m.get("commodity") == target_key),
            None,
        )
        if match is None and weekly_key == "brent":
            target_key = "wti"
            match = next(
                (m for m in weekly_markets if isinstance(m, Mapping) and m.get("commodity") == "wti"),
                None,
            )
        if match is not None:
            groups = match.get("groups")
            mm = next(
                (g for g in (groups or ()) if isinstance(g, Mapping) and g.get("category") == "managed_money"),
                None,
            ) if isinstance(groups, list) else None
            if mm is not None:
                try:
                    longs = int(mm.get("longs") or 0)
                    shorts = int(mm.get("shorts") or 0)
                    prev_l = int(mm.get("previous_longs") or 0)
                    prev_s = int(mm.get("previous_shorts") or 0)
                except (TypeError, ValueError):
                    mm = None
            if mm is not None:
                net_val = longs - shorts
                net_chg = net_val - (prev_l - prev_s)
                src_lbl, comm_lbl = _WEEKLY_COMMODITY_LABELS_RU.get(
                    target_key,
                    (str(match.get("source") or "CFTC"), target_key),
                )
                td = _fmt_short_date(match.get("trading_day"))
                meta_lbl = f"{comm_lbl}, {td}" if td else comm_lbl
                side_lbl = "лонг" if net_val > 0 else ("шорт" if net_val < 0 else "баланс")
                align = _alignment_tag_ru(net_val, net_chg, signal_direction)
                align_part = f" · {align}" if align else ""
                parts.append(
                    f"{src_lbl} ({meta_lbl}): фонды нетто {side_lbl} "
                    f"{_fmt_k(net_val)} (Δ{_fmt_k(net_chg)}){align_part}"
                )

    if not parts:
        return ""
    return "🌎 " + " · ".join(parts)

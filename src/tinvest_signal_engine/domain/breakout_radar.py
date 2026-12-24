"""Live MOEX PDH/PDL breakout & imminent-sweep radar (pure domain, 0 LLM tokens)."""

from __future__ import annotations

import html
from dataclasses import dataclass

from tinvest_signal_engine.domain.chart_models import filter_moex_session_prices
from tinvest_signal_engine.domain.futures_expiration import (
    filter_front_month_forts_prices,
)


@dataclass(frozen=True, slots=True)
class BreakoutItem:
    ticker: str
    last_price: float
    level_name: str  # "PDH" | "PDL"
    level_price: float
    diff_pct: float
    day_change_pct: float | None = None


@dataclass(frozen=True, slots=True)
class BreakoutRadarScan:
    above_pdh: tuple[BreakoutItem, ...]
    below_pdl: tuple[BreakoutItem, ...]
    near_levels: tuple[BreakoutItem, ...]
    scanned_count: int
    total_above_pdh: int = 0
    total_below_pdl: int = 0
    total_near_levels: int = 0


def _to_float(val: object) -> float | None:
    if val is None:
        return None
    try:
        return float(val)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def scan_pdh_pdl_breakouts(
    moex_prices: dict[str, object],
    moex_levels: dict[str, object],
    *,
    near_threshold_pct: float = 0.40,
    top_n: int = 5,
) -> BreakoutRadarScan:
    """Scan MOEX instruments for PDH/PDL breakouts and tight approaches."""
    moex_prices = filter_front_month_forts_prices(filter_moex_session_prices(moex_prices or {}))
    moex_levels = filter_front_month_forts_prices(filter_moex_session_prices(moex_levels or {}))
    price_by_base: dict[str, dict[str, object]] = {}
    for key, payload in (moex_prices or {}).items():
        if not isinstance(payload, dict):
            continue
        base = str(key).upper().split("_")[0].strip()
        if base and base not in price_by_base:
            price_by_base[base] = payload

    above: list[BreakoutItem] = []
    below: list[BreakoutItem] = []
    near: list[BreakoutItem] = []
    seen: set[str] = set()

    for key, lvl in (moex_levels or {}).items():
        if not isinstance(lvl, dict):
            continue
        base = str(key).upper().split("_")[0].strip()
        if not base or base in seen:
            continue
        pdh = _to_float(lvl.get("pdh"))
        pdl = _to_float(lvl.get("pdl"))
        if pdh is None or pdl is None or pdh <= 0 or pdl <= 0 or pdh <= pdl:
            continue
        p_row = price_by_base.get(base)
        last = _to_float((p_row or {}).get("last"))
        if last is None or last <= 0:
            last = _to_float(lvl.get("last"))
        if last is None or last <= 0:
            continue
        seen.add(base)
        day_chg = _to_float((p_row or {}).get("change_pct"))

        if last > pdh:
            pct = ((last - pdh) / pdh) * 100.0
            above.append(BreakoutItem(base, last, "PDH", pdh, pct, day_chg))
        elif last < pdl:
            pct = ((last - pdl) / pdl) * 100.0
            below.append(BreakoutItem(base, last, "PDL", pdl, pct, day_chg))
        else:
            pct_pdh = ((last - pdh) / pdh) * 100.0
            pct_pdl = ((last - pdl) / pdl) * 100.0
            if abs(pct_pdh) <= abs(pct_pdl):
                closest_name, closest_px, closest_diff = "PDH", pdh, pct_pdh
            else:
                closest_name, closest_px, closest_diff = "PDL", pdl, pct_pdl
            if abs(closest_diff) <= near_threshold_pct:
                near.append(BreakoutItem(base, last, closest_name, closest_px, closest_diff, day_chg))

    above.sort(key=lambda x: x.diff_pct, reverse=True)
    below.sort(key=lambda x: x.diff_pct)
    near.sort(key=lambda x: abs(x.diff_pct))
    cap = max(1, int(top_n))
    return BreakoutRadarScan(
        above_pdh=tuple(above[:cap]),
        below_pdl=tuple(below[:cap]),
        near_levels=tuple(near[:cap]),
        scanned_count=len(seen),
        total_above_pdh=len(above),
        total_below_pdl=len(below),
        total_near_levels=len(near),
    )


def _fmt_px(value: float) -> str:
    if abs(value) >= 10:
        return f"{value:,.2f}".replace(",", " ")
    trimmed = f"{value:.4f}".rstrip("0").rstrip(".")
    return trimmed if "." in trimmed else f"{value:.2f}"


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_breakout_radar_html(scan: BreakoutRadarScan) -> str:
    lines = [f"<b>Радар пробоев PDH / PDL MOEX</b> (проверено: {scan.scanned_count})"]
    if not (scan.above_pdh or scan.below_pdl or scan.near_levels):
        lines.append("• Все инструменты сейчас спокойно торгуются внутри диапазона пред. сессии.")
        return "\n".join(lines)

    if scan.above_pdh:
        lines.append("\n🚀 <b>Пробой PDH вверх:</b>")
        lines.extend(
            f"• <code>{html.escape(it.ticker)}</code>: {_fmt_px(it.last_price)} "
            f"(PDH {_fmt_px(it.level_price)}, <b>{_fmt_pct_2(it.diff_pct)}</b>)"
            for it in scan.above_pdh
        )

    if scan.below_pdl:
        lines.append("\n🔻 <b>Пробой PDL вниз:</b>")
        lines.extend(
            f"• <code>{html.escape(it.ticker)}</code>: {_fmt_px(it.last_price)} "
            f"(PDL {_fmt_px(it.level_price)}, <b>{_fmt_pct_2(it.diff_pct)}</b>)"
            for it in scan.below_pdl
        )

    if scan.near_levels:
        lines.append("\n🎯 <b>Вплотную к уровню (&lt; 0.4%):</b>")
        lines.extend(
            f"• <code>{html.escape(it.ticker)}</code>: {_fmt_px(it.last_price)} → "
            f"{it.level_name} {_fmt_px(it.level_price)} ({_fmt_pct_2(it.diff_pct)})"
            for it in scan.near_levels
        )

    return "\n".join(lines)

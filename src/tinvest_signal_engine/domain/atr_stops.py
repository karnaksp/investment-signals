"""Volatility-based ATR stop & 2R/3R target planner for MOEX instruments (0 LLM tokens)."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


@dataclass(frozen=True, slots=True)
class AtrStopPlan:
    ticker: str
    last_price: float
    atr_abs: float
    atr_pct: float
    multiplier: float
    stop_distance_abs: float
    stop_distance_pct: float
    long_stop: float
    long_t1_2r: float
    long_t2_3r: float
    short_stop: float
    short_t1_2r: float
    short_t2_3r: float
    volatility_bucket_ru: str
    source_note: str


def compute_atr_stop_plan(
    ticker: str,
    last_price: float,
    bar_ranges: Sequence[float],
    *,
    multiplier: float = 1.5,
    source_note: str = "",
) -> AtrStopPlan:
    """Compute adaptive stop distance and 2R/3R targets from recent high-low ranges."""
    clean_ticker = (ticker or "").upper().split("_")[0].strip()
    if not clean_ticker:
        raise ValueError("Укажите корректный тикер MOEX.")
    if not math.isfinite(last_price) or last_price <= 0:
        raise ValueError("Текущая цена должна быть больше нуля.")
    if not (0.25 <= multiplier <= 5.0):
        raise ValueError("Множитель ATR должен быть в диапазоне от 0.25 до 5.0.")
    pos_ranges = [float(r) for r in bar_ranges if r is not None and math.isfinite(float(r)) and float(r) > 0]
    if not pos_ranges:
        raise ValueError("Недостаточно данных о волатильности (диапазон цен пуст).")

    atr_abs = sum(pos_ranges) / len(pos_ranges)
    atr_pct = (atr_abs / last_price) * 100.0
    stop_dist = atr_abs * multiplier
    stop_pct = (stop_dist / last_price) * 100.0

    if atr_pct < 1.5:
        vol_ru = "Низкая (< 1.5%)"
    elif atr_pct < 3.0:
        vol_ru = "Умеренная (1.5–3%)"
    elif atr_pct < 5.0:
        vol_ru = "Повышенная (3–5%)"
    else:
        vol_ru = "Высокая (> 5% — уменьшите объём)"

    return AtrStopPlan(
        ticker=clean_ticker,
        last_price=last_price,
        atr_abs=atr_abs,
        atr_pct=atr_pct,
        multiplier=multiplier,
        stop_distance_abs=stop_dist,
        stop_distance_pct=stop_pct,
        long_stop=max(0.0001, last_price - stop_dist),
        long_t1_2r=last_price + 2.0 * stop_dist,
        long_t2_3r=last_price + 3.0 * stop_dist,
        short_stop=last_price + stop_dist,
        short_t1_2r=max(0.0001, last_price - 2.0 * stop_dist),
        short_t2_3r=max(0.0001, last_price - 3.0 * stop_dist),
        volatility_bucket_ru=vol_ru,
        source_note=source_note or "по диапазону MOEX",
    )


def _fmt_price(value: float) -> str:
    if abs(value) >= 10:
        return f"{value:,.2f}".replace(",", " ")
    trimmed = f"{value:.4f}".rstrip("0").rstrip(".")
    return trimmed if "." in trimmed else f"{value:.2f}"


def format_atr_usage_html() -> str:
    return (
        "<b>📏 Стоп и цели по волатильности (ATR)</b>\n"
        "• Пример: <code>/atr SBER</code> (множитель по умолчанию 1.5×)\n"
        "• С множителем: <code>/atr GAZP 2.0</code> (от 0.25 до 5.0)"
    )


def format_atr_plan_html(plan: AtrStopPlan) -> str:
    tkr = html.escape(plan.ticker)
    return (
        f"<b>ATR-план стопа · {tkr}</b>\n"
        f"• <b>Цена:</b> <code>{_fmt_price(plan.last_price)}</code>\n"
        f"• <b>ATR (диапазон):</b> <code>{_fmt_price(plan.atr_abs)}</code> ({plan.atr_pct:.2f}%)\n"
        f"• <b>Волатильность:</b> {html.escape(plan.volatility_bucket_ru)}\n"
        f"• <b>Дистанция стопа ({plan.multiplier:g}×):</b> <code>{_fmt_price(plan.stop_distance_abs)}</code> ({plan.stop_distance_pct:.2f}%)\n\n"
        "<b>Для ЛОНГА:</b>\n"
        f"• Стоп: <code>{_fmt_price(plan.long_stop)}</code> · "
        f"2R: <code>{_fmt_price(plan.long_t1_2r)}</code> · "
        f"3R: <code>{_fmt_price(plan.long_t2_3r)}</code>\n\n"
        "<b>Для ШОРТА:</b>\n"
        f"• Стоп: <code>{_fmt_price(plan.short_stop)}</code> · "
        f"2R: <code>{_fmt_price(plan.short_t1_2r)}</code> · "
        f"3R: <code>{_fmt_price(plan.short_t2_3r)}</code>\n\n"
        f"<i>Источник: {html.escape(plan.source_note)}.</i>"
    )

"""Pure domain calculators for position averaging (/avg) and net trade P&L (/pnl)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

DEFAULT_COMMISSION_PCT = 0.04  # per side (0.08% round-trip)
DEFAULT_NDFL_PCT = 13.0


@dataclass(frozen=True, slots=True)
class AverageEntryResult:
    legs_count: int
    total_qty: float
    total_cost_rub: float
    avg_price: float
    breakeven_long: float
    delta_vs_first_pct: float
    legs: tuple[tuple[float, float], ...] = ()


@dataclass(frozen=True, slots=True)
class TradePnlResult:
    side: str  # "long" | "short"
    entry_price: float
    exit_price: float
    qty: float
    notional_in: float
    notional_out: float
    move_pct: float
    gross_rub: float
    commission_rub: float
    tax_rub: float
    net_rub: float


def _fmt_px(val: float) -> str:
    if abs(val) >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if abs(val) >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _fmt_rub(val: float) -> str:
    return "0" if abs(val) < 0.5 else f"{val:,.0f}".replace(",", " ")


def format_avg_usage_html() -> str:
    return (
        "<b>🧮 Калькулятор средней цены (/avg)</b>\n"
        "• <code>/avg 270 100 265 200</code> — цена и объём каждого набора (от 2 до 6 пар)\n"
        "• Пример 3 докупок: <code>/avg 300 50 290 50 280 100</code>"
    )


def compute_average_entry(legs: Sequence[tuple[float, float]]) -> AverageEntryResult | None:
    valid = [
        (float(p), float(q))
        for p, q in legs
        if math.isfinite(p) and math.isfinite(q) and p > 0 and q > 0
    ][:6]
    if len(valid) < 2:
        return None
    total_qty = sum(q for _, q in valid)
    total_cost = sum(p * q for p, q in valid)
    if total_qty <= 0:
        return None
    avg_px = total_cost / total_qty
    first_px = valid[0][0]
    delta_pct = ((avg_px - first_px) / first_px) * 100.0
    breakeven = avg_px * (1.0 + (DEFAULT_COMMISSION_PCT * 2.0) / 100.0)
    return AverageEntryResult(
        legs_count=len(valid),
        total_qty=total_qty,
        total_cost_rub=total_cost,
        avg_price=avg_px,
        breakeven_long=breakeven,
        delta_vs_first_pct=delta_pct,
        legs=tuple(valid),
    )


def format_avg_entry_html(res: AverageEntryResult) -> str:
    qty_str = f"{res.total_qty:,.2f}".replace(",", " ") if res.total_qty % 1 else f"{int(res.total_qty):,}".replace(",", " ")
    legs_word = "набора" if 2 <= res.legs_count <= 4 else "наборов"
    return (
        f"<b>⚖️ Средняя цена позиции ({res.legs_count} {legs_word})</b>\n"
        f"• <b>Средняя входа:</b> <code>{_fmt_px(res.avg_price)}</code> ({_fmt_pct_2(res.delta_vs_first_pct)} к первому)\n"
        f"• <b>Безубыток (лонг, +0.08%):</b> <code>{_fmt_px(res.breakeven_long)}</code>\n"
        f"• <b>Общий объём:</b> {qty_str} шт. на <code>{_fmt_rub(res.total_cost_rub)} ₽</code>"
    )


def format_pnl_usage_html() -> str:
    return (
        "<b>💹 Калькулятор итога сделки (/pnl)</b>\n"
        "• <code>/pnl 270 280 100</code> — вход, выход, количество (лонг, комиссия 0.08% + НДФЛ 13%)\n"
        "• <code>/pnl 140 132 500 short</code> — расчёт для шорта"
    )


def compute_trade_pnl(
    *,
    entry_price: float,
    exit_price: float,
    qty: float,
    side: str = "long",
    commission_pct_per_side: float = DEFAULT_COMMISSION_PCT,
    ndfl_pct: float = DEFAULT_NDFL_PCT,
) -> TradePnlResult | None:
    if not all(math.isfinite(v) for v in (entry_price, exit_price, qty, commission_pct_per_side, ndfl_pct)):
        return None
    if entry_price <= 0 or exit_price <= 0 or qty <= 0:
        return None
    s_norm = "short" if (side or "").lower().strip() in {"short", "sell", "s", "шорт", "вниз", "продать"} else "long"
    sign = 1.0 if s_norm == "long" else -1.0
    n_in = entry_price * qty
    n_out = exit_price * qty
    move_pct = ((exit_price - entry_price) / entry_price) * 100.0 * sign
    gross = (exit_price - entry_price) * qty * sign
    comm = (n_in + n_out) * (max(0.0, commission_pct_per_side) / 100.0)
    pre_tax = gross - comm
    tax = pre_tax * (max(0.0, ndfl_pct) / 100.0) if pre_tax > 0 else 0.0
    net = pre_tax - tax
    return TradePnlResult(
        side=s_norm,
        entry_price=entry_price,
        exit_price=exit_price,
        qty=qty,
        notional_in=n_in,
        notional_out=n_out,
        move_pct=move_pct,
        gross_rub=gross,
        commission_rub=comm,
        tax_rub=tax,
        net_rub=net,
    )


def format_trade_pnl_html(res: TradePnlResult) -> str:
    side_ru = "ЛОНГ" if res.side == "long" else "ШОРТ"
    dot = "🟢" if res.net_rub >= 0.5 else ("🔴" if res.net_rub <= -0.5 else "⚪")
    qty_str = f"{res.qty:,.2f}".replace(",", " ") if res.qty % 1 else f"{int(res.qty):,}".replace(",", " ")
    return (
        f"<b>{dot} Итог сделки ({side_ru})</b>\n"
        f"• <b>Маршрут:</b> <code>{_fmt_px(res.entry_price)}</code> → <code>{_fmt_px(res.exit_price)}</code> ({_fmt_pct_2(res.move_pct)}) · {qty_str} шт.\n"
        f"• <b>До расходов:</b> <code>{_fmt_rub(res.gross_rub)} ₽</code>\n"
        f"• <b>Комиссия:</b> <code>{_fmt_rub(res.commission_rub)} ₽</code> · <b>НДФЛ:</b> <code>{_fmt_rub(res.tax_rub)} ₽</code>\n"
        f"• <b>Чистыми на счёт:</b> <b>{_fmt_rub(res.net_rub)} ₽</b>"
    )

"""Pure domain MOEX commission, breakeven, and NDFL 13% net profit calculator (/fee)."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass

DEFAULT_COMMISSION_PCT = 0.04  # per side (0.08% round-trip)
DEFAULT_NDFL_PCT = 13.0


@dataclass(frozen=True, slots=True)
class FeeScenarioRow:
    move_pct: float
    exit_price: float
    gross_rub: float
    commission_rub: float
    tax_rub: float
    net_rub: float


@dataclass(frozen=True, slots=True)
class FeeBreakdown:
    label: str
    side: str  # "long" | "short"
    entry_price: float
    qty: float
    notional_rub: float
    roundtrip_fee_rub: float
    breakeven_price: float
    commission_pct_per_side: float
    ndfl_pct: float
    scenarios: tuple[FeeScenarioRow, ...]


def _fmt_px(val: float) -> str:
    if abs(val) >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if abs(val) >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def _fmt_rub(val: float) -> str:
    return "0" if abs(val) < 0.5 else f"{val:,.0f}".replace(",", " ")


def format_fee_usage_html() -> str:
    return (
        "<b>💸 Калькулятор комиссий и НДФЛ (/fee)</b>\n"
        "• <code>/fee SBER 100</code> — расчёт по текущей цене (0.04% × 2 + НДФЛ 13%)\n"
        "• <code>/fee 300.5 200 short</code> — расчёт для шорта по своей цене входа"
    )


def compute_moex_fee_breakdown(
    *,
    label: str,
    entry_price: float,
    qty: float,
    side: str = "long",
    commission_pct_per_side: float = DEFAULT_COMMISSION_PCT,
    ndfl_pct: float = DEFAULT_NDFL_PCT,
) -> FeeBreakdown | None:
    if not all(math.isfinite(v) for v in (entry_price, qty, commission_pct_per_side, ndfl_pct)):
        return None
    if entry_price <= 0 or qty <= 0:
        return None
    eff_comm = max(0.0, float(commission_pct_per_side))
    eff_ndfl = max(0.0, float(ndfl_pct))
    s_norm = "short" if (side or "").lower().strip() in {"short", "sell", "s", "шорт", "вниз", "продать"} else "long"
    notional = entry_price * qty
    rt_rate = (eff_comm * 2.0) / 100.0
    rt_fee = notional * rt_rate
    breakeven = entry_price * (1.0 + rt_rate) if s_norm == "long" else entry_price * (1.0 - rt_rate)

    rows: list[FeeScenarioRow] = []
    for mv in (0.5, 1.0, 2.0, 3.0):
        sign = 1.0 if s_norm == "long" else -1.0
        exit_px = entry_price * (1.0 + sign * mv / 100.0)
        gross = (exit_px - entry_price) * qty * sign
        comm = (notional + exit_px * qty) * (eff_comm / 100.0)
        pre_tax = gross - comm
        tax = pre_tax * (eff_ndfl / 100.0) if pre_tax > 0 else 0.0
        net = pre_tax - tax
        rows.append(
            FeeScenarioRow(
                move_pct=mv,
                exit_price=exit_px,
                gross_rub=gross,
                commission_rub=comm,
                tax_rub=tax,
                net_rub=net,
            )
        )
    return FeeBreakdown(
        label=(label or "").strip()[:24],
        side=s_norm,
        entry_price=entry_price,
        qty=qty,
        notional_rub=notional,
        roundtrip_fee_rub=rt_fee,
        breakeven_price=breakeven,
        commission_pct_per_side=eff_comm,
        ndfl_pct=eff_ndfl,
        scenarios=tuple(rows),
    )


def format_fee_breakdown_html(fb: FeeBreakdown) -> str:
    side_ru = "ЛОНГ" if fb.side == "long" else "ШОРТ"
    qty_str = f"{fb.qty:,.2f}".replace(",", " ") if fb.qty % 1 else f"{int(fb.qty):,}".replace(",", " ")
    lines = [
        f"<b>💰 Комиссии и НДФЛ · {html.escape(fb.label)} ({side_ru})</b>",
        f"• <b>Объём:</b> {qty_str} × <code>{_fmt_px(fb.entry_price)}</code> = <code>{_fmt_rub(fb.notional_rub)} ₽</code>",
        f"• <b>Комиссия круг ({fb.commission_pct_per_side * 2:.2f}%):</b> <code>{_fmt_rub(fb.roundtrip_fee_rub)} ₽</code>",
        f"• <b>Безубыток:</b> <code>{_fmt_px(fb.breakeven_price)}</code>",
        "",
        f"<b>Чистая прибыль (после комиссии и НДФЛ {fb.ndfl_pct:.0f}%):</b>",
    ]
    mv_sign = "+" if fb.side == "long" else "-"
    lines.extend(
        f"• <b>{mv_sign}{r.move_pct:.1f}%</b> (выход <code>{_fmt_px(r.exit_price)}</code>): "
        f"чистыми <b>{_fmt_rub(r.net_rub)} ₽</b> (налог {_fmt_rub(r.tax_rub)} ₽)"
        for r in fb.scenarios
    )
    return "\n".join(lines)

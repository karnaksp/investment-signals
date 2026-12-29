"""Pure domain MOEX dividend yield, post-NDFL payout, and gap breakeven calculator (/div)."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass

from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark

DEFAULT_NDFL_PCT = 13.0


@dataclass(frozen=True, slots=True)
class DividendMathResult:
    label: str
    price: float
    div_rub: float
    gross_yield_pct: float
    net_yield_pct: float
    net_div_rub: float
    expected_gap_price: float
    gap_recovery_pct: float
    qty: float | None
    net_payout_rub: float | None
    ndfl_pct: float


def _fmt_px(val: float) -> str:
    if abs(val) >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if abs(val) >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def _fmt_rub(val: float) -> str:
    return "0" if abs(val) < 0.5 else f"{val:,.0f}".replace(",", " ")


def format_div_usage_html() -> str:
    return (
        "<b>💰 Дивидендный калькулятор (/div)</b>\n"
        "• <code>/div SBER 34.8</code> — доходность, НДФЛ 13% и расчёт дивгэпа\n"
        "• <code>/div 270.5 34.8 100</code> — с расчётом чистой выплаты на 100 шт."
    )


def compute_dividend_math(
    *,
    label: str,
    price: float,
    div_rub: float,
    qty: float | None = None,
    ndfl_pct: float = DEFAULT_NDFL_PCT,
) -> DividendMathResult | None:
    if not all(math.isfinite(v) for v in (price, div_rub, ndfl_pct)):
        return None
    if qty is not None and not math.isfinite(qty):
        return None
    if price <= 0 or div_rub <= 0 or div_rub >= price:
        return None
    gross_yield = (div_rub / price) * 100.0
    net_div = div_rub * (1.0 - max(0.0, ndfl_pct) / 100.0)
    net_yield = (net_div / price) * 100.0
    gap_px = price - net_div
    recovery_pct = ((price - gap_px) / gap_px) * 100.0 if gap_px > 0 else 0.0
    eff_qty = float(qty) if (qty is not None and qty > 0) else None
    payout = (net_div * eff_qty) if eff_qty is not None else None
    return DividendMathResult(
        label=(label or "").strip()[:24],
        price=price,
        div_rub=div_rub,
        gross_yield_pct=gross_yield,
        net_yield_pct=net_yield,
        net_div_rub=net_div,
        expected_gap_price=gap_px,
        gap_recovery_pct=recovery_pct,
        qty=eff_qty,
        net_payout_rub=payout,
        ndfl_pct=ndfl_pct,
    )


def format_dividend_math_html(
    res: DividendMathResult,
    *,
    lqdt_net_pct: float | None = None,
) -> str:
    bench = compute_cbr_benchmark().mmf_net_annual_pct if lqdt_net_pct is None else float(lqdt_net_pct)
    alpha = res.net_yield_pct - bench
    alpha_str = "0.00 п.п." if abs(alpha) < 0.005 else f"{alpha:+.2f} п.п."
    lines = [
        f"<b>💵 Дивиденды · {html.escape(res.label)}</b>",
        f"• <b>Цена:</b> <code>{_fmt_px(res.price)}</code> · <b>Выплата:</b> <code>{res.div_rub:g} ₽</code>",
        f"• <b>Доходность:</b> {res.gross_yield_pct:.2f}% грязными · <b>{res.net_yield_pct:.2f}%</b> чистыми (НДФЛ {res.ndfl_pct:.0f}%)",
        f"• <b>Чистый див. на акцию:</b> <code>{_fmt_px(res.net_div_rub)} ₽</code>",
        f"• <b>Ожид. дивгэп:</b> <code>{_fmt_px(res.expected_gap_price)}</code> (для закрытия нужно +{res.gap_recovery_pct:.2f}%)",
        f"• <b>К LQDT ({bench:.2f}% чистыми):</b> <b>{alpha_str}</b>",
    ]
    if res.qty is not None and res.net_payout_rub is not None:
        q_str = f"{res.qty:,.2f}".replace(",", " ") if res.qty % 1 else f"{int(res.qty):,}".replace(",", " ")
        lines.append(f"• <b>На {q_str} шт.:</b> чистыми <b>{_fmt_rub(res.net_payout_rub)} ₽</b>")
    return "\n".join(lines)

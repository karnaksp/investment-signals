"""Pure domain MOEX margin-loan carry cost and margin-call estimator (/margin)."""

from __future__ import annotations

import math
from dataclasses import dataclass

DEFAULT_MARGIN_RATE_PCT = 22.0


@dataclass(frozen=True, slots=True)
class MarginCarryResult:
    notional_rub: float
    leverage: float
    annual_rate_pct: float
    own_capital_rub: float
    borrowed_rub: float
    daily_cost_rub: float
    weekly_cost_rub: float
    monthly_cost_rub: float
    daily_drag_on_own_pct: float
    approx_margin_call_drop_pct: float


def _fmt_rub(val: float) -> str:
    return "0" if abs(val) < 0.5 else f"{val:,.0f}".replace(",", " ")


def format_margin_usage_html() -> str:
    return (
        "<b>⚖️ Стоимость плеча (/margin)</b>\n"
        "• <code>/margin 500000 2 22</code> — объём позиции, плечо, ставка % годовых\n"
        "• <code>/margin 300000 3</code> — ставка по умолчанию 22% годовых"
    )


def compute_margin_carry(
    *,
    notional_rub: float,
    leverage: float = 2.0,
    annual_rate_pct: float = DEFAULT_MARGIN_RATE_PCT,
) -> MarginCarryResult | None:
    if not all(math.isfinite(v) for v in (notional_rub, leverage, annual_rate_pct)):
        return None
    if notional_rub <= 0 or leverage <= 1.0 or leverage > 20.0 or annual_rate_pct < 0 or annual_rate_pct > 100.0:
        return None
    own = notional_rub / leverage
    borrowed = notional_rub - own
    daily = borrowed * (annual_rate_pct / 100.0) / 365.0
    weekly = daily * 7.0
    monthly = daily * 30.0
    daily_drag = (daily / own) * 100.0 if own > 0 else 0.0
    # Approximate maintenance margin = 25% of remaining position value
    denom = 0.75 * notional_rub
    mc_drop = max(0.0, (1.0 - borrowed / denom) * 100.0) if denom > 0 and borrowed < denom else 0.0
    return MarginCarryResult(
        notional_rub=notional_rub,
        leverage=leverage,
        annual_rate_pct=annual_rate_pct,
        own_capital_rub=own,
        borrowed_rub=borrowed,
        daily_cost_rub=daily,
        weekly_cost_rub=weekly,
        monthly_cost_rub=monthly,
        daily_drag_on_own_pct=daily_drag,
        approx_margin_call_drop_pct=mc_drop,
    )


def format_margin_carry_html(res: MarginCarryResult) -> str:
    mc_txt = "0.0%" if res.approx_margin_call_drop_pct < 0.05 else f"-{res.approx_margin_call_drop_pct:.1f}%"
    monthly_drag = (res.monthly_cost_rub / res.own_capital_rub) * 100.0 if res.own_capital_rub > 0 else 0.0
    return (
        f"<b>🏦 Стоимость плеча ({res.leverage:g}× · {res.annual_rate_pct:g}% годовых)</b>\n"
        f"• <b>Позиция:</b> <code>{_fmt_rub(res.notional_rub)} ₽</code> "
        f"(свои <code>{_fmt_rub(res.own_capital_rub)} ₽</code> / заём <code>{_fmt_rub(res.borrowed_rub)} ₽</code>)\n"
        f"• <b>Плата за перенос:</b> <code>{_fmt_rub(res.daily_cost_rub)} ₽/день</code> · "
        f"<code>{_fmt_rub(res.weekly_cost_rub)} ₽/нед.</code> · "
        f"<b>{_fmt_rub(res.monthly_cost_rub)} ₽/мес.</b>\n"
        f"• <b>Нагрузка на свой капитал:</b> {res.daily_drag_on_own_pct:.3f}%/день (~{monthly_drag:.2f}%/мес.)\n"
        f"• <b>Ориентир маржин-колла (25%):</b> падение на <b>{mc_txt}</b>"
    )

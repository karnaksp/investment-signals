"""Pure domain position sizer and R:R target calculator (/riskcalc)."""

from __future__ import annotations

import html
import math
import re
from dataclasses import dataclass

DEFAULT_RISK_RUB = 10_000.0
MIN_STOP_PCT = 0.05
MAX_STOP_PCT = 50.0


@dataclass(frozen=True, slots=True)
class PositionSizePlan:
    ticker: str
    side: str  # "long" | "short"
    entry_price: float
    stop_price: float
    stop_distance_pct: float
    risk_rub: float
    used_default_risk: bool
    position_value_rub: float
    approx_qty: float
    tp_2r: float
    tp_3r: float


def format_riskcalc_usage_html() -> str:
    return (
        "<b>🛡 Калькулятор позиции (/riskcalc)</b>\n"
        "• <code>/riskcalc SBER 295</code> — стоп по цене (риск из <code>/risk</code> или 10 000 ₽)\n"
        "• <code>/riskcalc SBER 1.5% 10000</code> — стоп в % от цены и риск в ₽\n"
        "• <code>/riskcalc GDH7 3700 5000</code> — авто-шорт, если стоп выше текущей цены\n"
        "• <code>/riskcalc SBER +2% 8000</code> — шорт со стопом на +2% выше цены"
    )


def _fmt_num(val: float) -> str:
    if abs(val) >= 1000:
        return f"{val:,.1f}".replace(",", " ")
    if abs(val) >= 10:
        return f"{val:.2f}"
    return f"{val:.4f}"


def compute_position_size(
    *,
    ticker: str,
    entry_price: float,
    stop_token: str,
    risk_rub: float | None = None,
    profile_risk_rub: float | None = None,
) -> tuple[PositionSizePlan | None, str]:
    clean_ticker = (ticker or "").upper().split("_")[0].strip()
    if not clean_ticker or not math.isfinite(entry_price) or entry_price <= 0:
        return None, "Не удалось определить текущую цену инструмента."

    raw_stop = (stop_token or "").strip().replace(",", ".").replace(" ", "")
    if not raw_stop:
        return None, format_riskcalc_usage_html()

    side = "long"
    stop_price = 0.0
    m_pct = re.fullmatch(r"([+-]?)([0-9]+(?:\.[0-9]+)?)%", raw_stop)
    if m_pct:
        sign = m_pct.group(1)
        pct = float(m_pct.group(2))
        if sign == "+":
            side = "short"
            stop_price = entry_price * (1.0 + pct / 100.0)
        else:
            side = "long"
            stop_price = entry_price * (1.0 - pct / 100.0)
    else:
        try:
            stop_price = float(raw_stop)
        except ValueError:
            return None, format_riskcalc_usage_html()
        if not math.isfinite(stop_price) or stop_price <= 0:
            return None, "Цена стопа должна быть положительной."
        if abs(stop_price - entry_price) <= 1e-12:
            return None, "Стоп совпадает с текущей ценой — укажите другое значение."
        side = "long" if stop_price < entry_price else "short"

    stop_dist_abs = abs(entry_price - stop_price)
    stop_dist_pct = (stop_dist_abs / entry_price) * 100.0
    if stop_dist_pct < MIN_STOP_PCT or stop_dist_pct > MAX_STOP_PCT:
        return (
            None,
            f"Дистанция до стопа <code>{stop_dist_pct:.2f}%</code> вне рабочего диапазона "
            f"({MIN_STOP_PCT:.2f}%–{MAX_STOP_PCT:.0f}%). Проверьте цену стопа.",
        )

    used_default = False
    if risk_rub is not None and math.isfinite(risk_rub) and risk_rub > 0:
        effective_risk = float(risk_rub)
    elif profile_risk_rub is not None and math.isfinite(profile_risk_rub) and profile_risk_rub > 0:
        effective_risk = float(profile_risk_rub)
    else:
        effective_risk = DEFAULT_RISK_RUB
        used_default = True

    position_value_rub = effective_risk / (stop_dist_pct / 100.0)
    approx_qty = position_value_rub / entry_price
    if side == "long":
        tp_2r = entry_price + 2.0 * stop_dist_abs
        tp_3r = entry_price + 3.0 * stop_dist_abs
    else:
        tp_2r = max(0.0, entry_price - 2.0 * stop_dist_abs)
        tp_3r = max(0.0, entry_price - 3.0 * stop_dist_abs)

    return (
        PositionSizePlan(
            ticker=clean_ticker,
            side=side,
            entry_price=entry_price,
            stop_price=stop_price,
            stop_distance_pct=stop_dist_pct,
            risk_rub=effective_risk,
            used_default_risk=used_default,
            position_value_rub=position_value_rub,
            approx_qty=approx_qty,
            tp_2r=tp_2r,
            tp_3r=tp_3r,
        ),
        "",
    )


def format_position_size_html(plan: PositionSizePlan) -> str:
    side_ru = "ЛОНГ" if plan.side == "long" else "ШОРТ"
    risk_note = " (по умолч., задайте /risk)" if plan.used_default_risk else ""
    qty_str = f"{plan.approx_qty:,.2f}".replace(",", " ") if plan.approx_qty < 10 else f"{plan.approx_qty:,.0f}".replace(",", " ")
    pos_val_str = f"{plan.position_value_rub:,.0f}".replace(",", " ")
    risk_str = f"{plan.risk_rub:,.0f}".replace(",", " ")
    tp_2r_str = _fmt_num(plan.tp_2r) if plan.tp_2r > 0 else "—"
    tp_3r_str = _fmt_num(plan.tp_3r) if plan.tp_3r > 0 else "—"
    return (
        f"<b>Расчёт позиции · {html.escape(plan.ticker)} ({side_ru})</b>\n"
        f"• <b>Вход:</b> <code>{_fmt_num(plan.entry_price)}</code>\n"
        f"• <b>Стоп:</b> <code>{_fmt_num(plan.stop_price)}</code> ({plan.stop_distance_pct:.2f}%)\n"
        f"• <b>Риск:</b> <code>{risk_str} ₽</code>{risk_note}\n"
        f"• <b>Объём позиции:</b> <code>{pos_val_str} ₽</code> (~{qty_str} шт./контр.)\n"
        f"• <b>Цели:</b> 1:2 → <code>{tp_2r_str}</code> · 1:3 → <code>{tp_3r_str}</code>"
    )

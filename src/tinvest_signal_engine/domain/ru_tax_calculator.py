"""Russian MOEX investor progressive NDFL (13% / 15%) & loss-offset calculator (0 LLM tokens)."""

from __future__ import annotations

import math
from dataclasses import dataclass

BRACKET_THRESHOLD_RUB: float = 2_400_000.0


@dataclass(frozen=True, slots=True)
class RuTaxResult:
    gross_profit_rub: float
    loss_offset_rub: float
    taxable_base_rub: float
    tax_13_rub: float
    tax_15_rub: float
    total_tax_rub: float
    net_profit_rub: float
    effective_rate_pct: float
    tax_saved_by_loss_rub: float


def _calc_progressive(base: float) -> tuple[float, float]:
    tier1 = min(base, BRACKET_THRESHOLD_RUB)
    tier2 = max(0.0, base - BRACKET_THRESHOLD_RUB)
    return tier1 * 0.13, tier2 * 0.15


def compute_ru_investment_tax(
    gross_profit_rub: float,
    *,
    loss_offset_rub: float = 0.0,
) -> RuTaxResult:
    """Compute progressive Russian investment NDFL (13% up to 2.4M RUB, 15% above)."""
    if not math.isfinite(gross_profit_rub):
        raise ValueError("Прибыль должна быть конечным числом.")
    if gross_profit_rub < 0:
        raise ValueError("Прибыль должна быть неотрицательным числом.")
    if not math.isfinite(loss_offset_rub):
        raise ValueError("Сальдируемый убыток должен быть конечным числом.")
    if loss_offset_rub < 0:
        raise ValueError("Сальдируемый убыток не может быть отрицательным.")

    taxable_base = max(0.0, gross_profit_rub - loss_offset_rub)
    tax_13, tax_15 = _calc_progressive(taxable_base)
    total_tax = tax_13 + tax_15

    no_offset_13, no_offset_15 = _calc_progressive(gross_profit_rub)
    tax_saved = max(0.0, (no_offset_13 + no_offset_15) - total_tax)
    net_profit = gross_profit_rub - total_tax
    effective_rate = (total_tax / gross_profit_rub * 100.0) if gross_profit_rub > 0 else 0.0

    return RuTaxResult(
        gross_profit_rub=gross_profit_rub,
        loss_offset_rub=loss_offset_rub,
        taxable_base_rub=taxable_base,
        tax_13_rub=tax_13,
        tax_15_rub=tax_15,
        total_tax_rub=total_tax,
        net_profit_rub=net_profit,
        effective_rate_pct=effective_rate,
        tax_saved_by_loss_rub=tax_saved,
    )


def _fmt_rub(value: float) -> str:
    return "0 ₽" if abs(value) < 0.5 else f"{value:,.0f}".replace(",", " ") + " ₽"


def format_ru_tax_usage_html() -> str:
    return (
        "<b>🧾 Калькулятор НДФЛ инвестора РФ (13% / 15%)</b>\n"
        "• Пример: <code>/tax 3400000</code> (прибыль за год)\n"
        "• С убытком: <code>/tax 3400000 500000</code> (сальдирование)\n"
        "<i>Порог повышенной ставки 15% — свыше 2 400 000 ₽ в год.</i>"
    )


def format_ru_tax_html(res: RuTaxResult) -> str:
    lines = [
        "<b>Расчёт НДФЛ инвестора РФ</b>",
        f"• <b>Прибыль (до налога):</b> <code>{_fmt_rub(res.gross_profit_rub)}</code>",
    ]
    if res.loss_offset_rub >= 0.5:
        lines.append(f"• <b>Сальдируемый убыток:</b> <code>-{_fmt_rub(res.loss_offset_rub)}</code>")
    lines.extend(
        [
            f"• <b>Налоговая база:</b> <code>{_fmt_rub(res.taxable_base_rub)}</code>",
            f"• <b>Ставка 13% (до 2,4 млн ₽):</b> <code>{_fmt_rub(res.tax_13_rub)}</code>",
            f"• <b>Ставка 15% (свыше 2,4 млн ₽):</b> <code>{_fmt_rub(res.tax_15_rub)}</code>",
            f"• <b>Итого налог:</b> <b>{_fmt_rub(res.total_tax_rub)}</b> (эфф. {res.effective_rate_pct:.2f}%)",
        ]
    )
    if res.tax_saved_by_loss_rub >= 0.5:
        lines.append(f"• <b>Экономия от сальдирования:</b> <b>{_fmt_rub(res.tax_saved_by_loss_rub)}</b>")
    lines.append(f"• <b>Чистая прибыль:</b> <b>{_fmt_rub(res.net_profit_rub)}</b>")
    lines.append("")
    lines.append(
        "<i>Убытки можно сальдировать между брокерами и переносить до 10 лет. "
        "По акциям РФ при владении от 3 лет действует ЛДВ (до 3 млн ₽ в год).</i>"
    )
    return "\n".join(lines)

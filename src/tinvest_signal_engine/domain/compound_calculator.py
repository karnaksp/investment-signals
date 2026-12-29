"""Pure domain compound equity growth and drawdown-recovery calculator (/compound)."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CompoundMilestone:
    month: int
    capital_rub: float
    profit_rub: float


@dataclass(frozen=True, slots=True)
class CompoundResult:
    start_rub: float
    monthly_pct: float
    months: int
    final_rub: float
    total_profit_rub: float
    total_return_pct: float
    net_after_ndfl_rub: float
    milestones: tuple[CompoundMilestone, ...]


def _fmt_rub(val: float) -> str:
    return "0" if abs(val) < 0.5 else f"{val:,.0f}".replace(",", " ")


def format_compound_usage_html() -> str:
    return (
        "<b>📈 Сложный процент и выход из просадки (/compound)</b>\n"
        "• <code>/compound 500000 5 12</code> — капитал, % в месяц, месяцев\n"
        "• <code>/compound -20%</code> — сколько % нужно для выхода из просадки"
    )


def compute_drawdown_recovery_pct(drawdown_pct: float) -> float | None:
    dd = abs(float(drawdown_pct))
    if not math.isfinite(dd) or dd <= 0 or dd >= 99.0:
        return None
    return (dd / (100.0 - dd)) * 100.0


def format_drawdown_recovery_html(drawdown_pct: float, recovery_pct: float) -> str:
    dd = abs(drawdown_pct)
    return (
        f"<b>🔄 Выход из просадки -{dd:g}%</b>\n"
        f"• Чтобы вернуться в безубыток, нужен рост <b>+{recovery_pct:.1f}%</b> от текущего счёта.\n"
        f"• <i>Ориентир: при просадке 20% нужен +25%, при 50% нужен +100%.</i>"
    )


def compute_compound_growth(
    *,
    start_rub: float,
    monthly_pct: float,
    months: int,
    ndfl_pct: float = 13.0,
) -> CompoundResult | None:
    if not all(math.isfinite(v) for v in (start_rub, monthly_pct, ndfl_pct)):
        return None
    if start_rub <= 0 or monthly_pct <= 0 or monthly_pct > 100.0 or months < 1 or months > 120:
        return None
    rate = monthly_pct / 100.0
    try:
        final = start_rub * ((1.0 + rate) ** months)
    except OverflowError:
        return None
    profit = final - start_rub
    if not (math.isfinite(final) and math.isfinite(profit)):
        return None
    total_ret = (profit / start_rub) * 100.0
    net_final = start_rub + profit * (1.0 - max(0.0, ndfl_pct) / 100.0)
    if not (math.isfinite(total_ret) and math.isfinite(net_final)):
        return None

    checkpoints = sorted({m for m in (3, 6, 12, 24, 36, months) if 1 <= m <= months})
    milestones = tuple(
        CompoundMilestone(
            month=m,
            capital_rub=start_rub * ((1.0 + rate) ** m),
            profit_rub=start_rub * ((1.0 + rate) ** m) - start_rub,
        )
        for m in checkpoints[-5:]
    )
    return CompoundResult(
        start_rub=start_rub,
        monthly_pct=monthly_pct,
        months=months,
        final_rub=final,
        total_profit_rub=profit,
        total_return_pct=total_ret,
        net_after_ndfl_rub=net_final,
        milestones=milestones,
    )


def _fmt_pct_1(val: float) -> str:
    return "0.0%" if abs(val) < 0.05 else f"{val:+.1f}%"


def format_compound_html(res: CompoundResult) -> str:
    lines = [
        f"<b>📈 Сложный процент ({res.monthly_pct:g}%/мес. · {res.months} мес.)</b>",
        f"• <b>Старт:</b> <code>{_fmt_rub(res.start_rub)} ₽</code> → <b>Итог:</b> <b>{_fmt_rub(res.final_rub)} ₽</b> ({_fmt_pct_1(res.total_return_pct)})",
        f"• <b>Прибыль до налога:</b> <code>{_fmt_rub(res.total_profit_rub)} ₽</code>",
        f"• <b>После НДФЛ 13%:</b> <b>{_fmt_rub(res.net_after_ndfl_rub)} ₽</b>",
        "",
        "<b>Контрольные точки:</b>",
    ]
    lines.extend(
        f"• {m.month} мес.: <code>{_fmt_rub(m.capital_rub)} ₽</code> (+{_fmt_rub(m.profit_rub)} ₽)"
        for m in res.milestones
    )
    return "\n".join(lines)

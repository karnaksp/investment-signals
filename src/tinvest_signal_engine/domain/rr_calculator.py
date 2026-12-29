"""Pure Risk:Reward (R:R) & breakeven win-rate calculator for Telegram (0 LLM tokens)."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RiskRewardResult:
    label: str
    direction: str  # "long" | "short"
    entry: float
    stop: float
    target: float
    risk_abs: float
    reward_abs: float
    risk_pct: float
    reward_pct: float
    rr_ratio: float
    breakeven_win_rate_pct: float
    ev_at_40_r: float
    ev_at_50_r: float
    ev_at_60_r: float
    quality_label: str


def compute_risk_reward(
    entry: float,
    stop: float,
    target: float,
    *,
    label: str = "",
) -> RiskRewardResult:
    """Compute Risk:Reward ratio, breakeven win rate, and expected R values."""
    if not all(math.isfinite(v) for v in (entry, stop, target)) or entry <= 0 or stop <= 0 or target <= 0:
        raise ValueError("Цена входа, стоп и цель должны быть больше нуля.")

    if stop < entry < target:
        direction = "long"
    elif target < entry < stop:
        direction = "short"
    else:
        raise ValueError("Стоп и цель должны быть по разные стороны от цены входа.")

    risk_abs = abs(entry - stop)
    reward_abs = abs(target - entry)
    risk_pct = (risk_abs / entry) * 100.0
    reward_pct = (reward_abs / entry) * 100.0
    rr_ratio = reward_abs / risk_abs
    breakeven_win_rate_pct = 100.0 / (1.0 + rr_ratio)

    ev_at_40_r = 0.40 * rr_ratio - 0.60
    ev_at_50_r = 0.50 * rr_ratio - 0.50
    ev_at_60_r = 0.60 * rr_ratio - 0.40

    if rr_ratio >= 3.0:
        quality_label = "Отличная асимметрия (≥ 3R)"
    elif rr_ratio >= 2.0:
        quality_label = "Хорошее соотношение (≥ 2R)"
    elif rr_ratio >= 1.5:
        quality_label = "Рабочее соотношение (≥ 1.5R)"
    else:
        quality_label = "Слабое соотношение (< 1.5R — нужен высокий винрейт)"

    return RiskRewardResult(
        label=label.strip().upper(),
        direction=direction,
        entry=entry,
        stop=stop,
        target=target,
        risk_abs=risk_abs,
        reward_abs=reward_abs,
        risk_pct=risk_pct,
        reward_pct=reward_pct,
        rr_ratio=rr_ratio,
        breakeven_win_rate_pct=breakeven_win_rate_pct,
        ev_at_40_r=ev_at_40_r,
        ev_at_50_r=ev_at_50_r,
        ev_at_60_r=ev_at_60_r,
        quality_label=quality_label,
    )


def _fmt_price(value: float) -> str:
    if value >= 10:
        return f"{value:,.2f}".replace(",", " ")
    return f"{value:.4f}".rstrip("0").rstrip(".")


def _fmt_r(val: float) -> str:
    return "0.00R" if abs(val) < 0.005 else f"{val:+.2f}R"


def format_rr_usage_html() -> str:
    return (
        "<b>⚖️ Калькулятор риск/прибыль (R:R)</b>\n"
        "• По ценам: <code>/rr 270 264 288</code> (вход, стоп, цель)\n"
        "• По тикеру: <code>/rr SBER 264 288</code> (вход возьмётся из рынка)\n"
        "<i>Направление (long / short) определяется автоматически.</i>"
    )


def format_rr_html(res: RiskRewardResult) -> str:
    dir_ru = "ЛОНГ" if res.direction == "long" else "ШОРТ"
    title_suffix = f" · {html.escape(res.label)}" if res.label else ""
    return (
        f"<b>Расчёт R:R{title_suffix} ({dir_ru})</b>\n"
        f"• <b>Вход:</b> <code>{_fmt_price(res.entry)}</code> · "
        f"<b>Стоп:</b> <code>{_fmt_price(res.stop)}</code> · "
        f"<b>Цель:</b> <code>{_fmt_price(res.target)}</code>\n"
        f"• <b>Риск:</b> <code>-{_fmt_price(res.risk_abs)}</code> ({res.risk_pct:.2f}%)\n"
        f"• <b>Потенциал:</b> <code>+{_fmt_price(res.reward_abs)}</code> ({res.reward_pct:.2f}%)\n"
        f"• <b>Соотношение R:R:</b> <b>1 : {res.rr_ratio:.2f}</b>\n"
        f"• <b>Безубыточный винрейт:</b> <b>{res.breakeven_win_rate_pct:.1f}%</b>\n"
        f"• <b>Оценка:</b> {html.escape(res.quality_label)}\n\n"
        "<b>Матожидание на сделку (в R):</b>\n"
        f"• при 40% побед: <code>{_fmt_r(res.ev_at_40_r)}</code>\n"
        f"• при 50% побед: <code>{_fmt_r(res.ev_at_50_r)}</code>\n"
        f"• при 60% побед: <code>{_fmt_r(res.ev_at_60_r)}</code>"
    )

"""Pure domain Kelly Criterion and half-Kelly optimal position risk calculator (/kelly)."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class KellyResult:
    source_label: str
    win_rate_pct: float
    avg_win_pct: float
    avg_loss_pct: float
    payoff_ratio: float
    expectancy_pct: float
    full_kelly_pct: float
    half_kelly_pct: float
    quarter_kelly_pct: float
    verdict_ru: str


def format_kelly_usage_html() -> str:
    return (
        "<b>🎯 Критерий Келли (/kelly)</b>\n"
        "• <code>/kelly 55 2 1</code> — % побед, ср. прибыль %, ср. убыток %\n"
        "• <code>/kelly</code> — авторасчёт по дневнику <code>/journal</code> (от 5 сделок)"
    )


def compute_kelly(
    *,
    win_rate_pct: float,
    avg_win_pct: float,
    avg_loss_pct: float,
    source_label: str = "Расчёт",
) -> KellyResult | None:
    if not all(math.isfinite(v) for v in (win_rate_pct, avg_win_pct, avg_loss_pct)):
        return None
    if win_rate_pct <= 0 or win_rate_pct >= 100 or avg_win_pct <= 0 or avg_loss_pct <= 0:
        return None
    p = win_rate_pct / 100.0
    q = 1.0 - p
    b = avg_win_pct / avg_loss_pct
    full_k = (p - q / b) * 100.0
    expectancy = p * avg_win_pct - q * avg_loss_pct
    half_k = max(0.0, min(25.0, full_k / 2.0))
    quarter_k = max(0.0, min(15.0, full_k / 4.0))
    if expectancy < -1e-9:
        verdict = "Отрицательное мат. ожидание — риск-менеджмент не спасает, пересмотрите стратегию."
    elif expectancy <= 1e-9:
        verdict = "Нулевое мат. ожидание (безубыток) — без статистического перевеса комиссия уведёт в минус."
    elif half_k >= 5.0:
        verdict = "Сильное преимущество — практичный ориентир 1/4 или 1/2 Келли."
    else:
        verdict = "Умеренное преимущество — держите риск 0.5%–1.5% на сделку."
    return KellyResult(
        source_label=source_label,
        win_rate_pct=win_rate_pct,
        avg_win_pct=avg_win_pct,
        avg_loss_pct=avg_loss_pct,
        payoff_ratio=b,
        expectancy_pct=expectancy,
        full_kelly_pct=full_k,
        half_kelly_pct=half_k,
        quarter_kelly_pct=quarter_k,
        verdict_ru=verdict,
    )


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def _fmt_k_1(val: float) -> str:
    return "0.0%" if abs(val) < 0.05 else f"{val:.1f}%"


def format_kelly_html(res: KellyResult) -> str:
    return (
        f"<b>🎯 Формула Келли · {html.escape(res.source_label)}</b>\n"
        f"• <b>Вводные:</b> в плюс {res.win_rate_pct:.1f}% · ср. +{res.avg_win_pct:.2f}% / -{res.avg_loss_pct:.2f}% "
        f"(R:R = {res.payoff_ratio:.2f})\n"
        f"• <b>Мат. ожидание:</b> <b>{_fmt_pct_2(res.expectancy_pct)}</b> на сделку\n"
        f"• <b>Полный Келли:</b> <code>{_fmt_k_1(res.full_kelly_pct)}</code> (агрессивно)\n"
        f"• <b>1/2 Келли:</b> <b>{res.half_kelly_pct:.1f}%</b> · <b>1/4 Келли:</b> <code>{res.quarter_kelly_pct:.1f}%</code>\n\n"
        f"<i>{html.escape(res.verdict_ru)}</i>"
    )

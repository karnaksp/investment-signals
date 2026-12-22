"""Pure domain MOEX portfolio shock stress-test (/stress)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

SECTOR_BETA_MAP: dict[str, float] = {
    "IT и ритейл": 1.25,
    "Финансы": 1.10,
    "Металлы": 1.05,
    "Нефтегаз": 0.95,
    "Энергетика и пром.": 1.00,
    "Фьючерсы": 1.30,
    "Криптовалюта": 1.80,
    "Неоактивы США": 1.35,
    "ИИ и технологии": 1.40,
    "Полупроводники и ИИ": 1.45,
    "Бигтех США": 1.25,
    "Электромобили и ИИ": 1.60,
    "Финтех и крипто США": 1.65,
}


@dataclass(frozen=True, slots=True)
class StressPositionInput:
    ticker: str
    side: str  # "long" | "short"
    notional_rub: float
    sector: str = "IT и ритейл"


@dataclass(frozen=True, slots=True)
class StressScenarioRow:
    shock_pct: float
    pnl_rub: float
    pnl_pct: float


@dataclass(frozen=True, slots=True)
class PortfolioStressReport:
    source_label: str
    total_exposure_rub: float
    long_exposure_rub: float
    short_exposure_rub: float
    scenarios: tuple[StressScenarioRow, ...]
    top_risk_ticker: str
    top_risk_share_pct: float


def _fmt_rub(val: float) -> str:
    return f"{val:,.0f}".replace(",", " ")


def _fmt_signed_rub(val: float) -> str:
    if abs(val) < 0.5:
        return "0 ₽"
    return f"{val:+,.0f} ₽".replace(",", " ")


def _fmt_pct_0(val: float) -> str:
    return "0%" if abs(val) < 0.5 else f"{val:+.0f}%"


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def compute_portfolio_stress(
    positions: Sequence[StressPositionInput],
    *,
    source_label: str = "Портфель",
    shocks: Sequence[float] = (-1.0, -3.0, -5.0, 3.0),
) -> PortfolioStressReport | None:
    valid = [p for p in positions if p.notional_rub > 0]
    if not valid:
        return None
    long_exp = sum(p.notional_rub for p in valid if p.side == "long")
    short_exp = sum(p.notional_rub for p in valid if p.side == "short")
    total_exp = long_exp + short_exp
    if total_exp <= 0:
        return None

    scenarios: list[StressScenarioRow] = []
    for sh in shocks:
        pnl = 0.0
        for p in valid:
            beta = SECTOR_BETA_MAP.get(p.sector, 1.0)
            sign = 1.0 if p.side == "long" else -1.0
            pnl += sign * p.notional_rub * (sh * beta / 100.0)
        scenarios.append(StressScenarioRow(shock_pct=sh, pnl_rub=pnl, pnl_pct=(pnl / total_exp) * 100.0))

    by_ticker: dict[str, float] = {}
    for p in valid:
        t = p.ticker.upper()
        by_ticker[t] = by_ticker.get(t, 0.0) + p.notional_rub
    top_t, top_val = max(by_ticker.items(), key=lambda x: x[1])
    top_share = (top_val / total_exp) * 100.0

    return PortfolioStressReport(
        source_label=source_label,
        total_exposure_rub=total_exp,
        long_exposure_rub=long_exp,
        short_exposure_rub=short_exp,
        scenarios=tuple(scenarios),
        top_risk_ticker=top_t,
        top_risk_share_pct=top_share,
    )


def format_portfolio_stress_html(report: PortfolioStressReport | None) -> str:
    if report is None:
        return (
            "<b>🧪 Стресс-тест портфеля (/stress)</b>\n"
            "• Открытых позиций пока нет.\n"
            "• Подключите портфель Т-Инвестиций в ЛС: <code>/connect</code>"
        )
    lines = [
        f"<b>🧪 Стресс-тест · {html.escape(report.source_label)}</b>",
        f"• <b>Экспозиция:</b> <code>{_fmt_rub(report.total_exposure_rub)} ₽</code> "
        f"(лонг {_fmt_rub(report.long_exposure_rub)} ₽ / шорт {_fmt_rub(report.short_exposure_rub)} ₽)",
        f"• <b>Главный риск:</b> <b>{html.escape(report.top_risk_ticker)}</b> ({report.top_risk_share_pct:.0f}% объёма)",
        "",
        "<b>Сценарии шока индекса MOEX (с учётом бета-секторов):</b>",
    ]
    for s in report.scenarios:
        dot = "⚪" if abs(s.pnl_rub) < 0.5 else ("🟢" if s.pnl_rub > 0 else "🔴")
        lines.append(
            f"{dot} MOEX <b>{_fmt_pct_0(s.shock_pct)}</b> → "
            f"<b>{_fmt_signed_rub(s.pnl_rub)}</b> ({_fmt_pct_2(s.pnl_pct)})"
        )
    return "\n".join(lines)

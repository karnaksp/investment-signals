"""Pure domain 'What If I Traded All Signals?' equity simulator (/whatif)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.chart_models import EquityCurveData

if TYPE_CHECKING:
    from collections.abc import Sequence

ROUND_TRIP_FEE_PCT = 0.08  # 0.04% entry + 0.04% exit


@dataclass(frozen=True, slots=True)
class SignalTradeOutcome:
    ticker: str
    signal_type: str
    return_pct: float
    label: str = ""


def _fmt_pct_1(val: float) -> str:
    return "0.0%" if abs(val) < 0.05 else f"{val:+.1f}%"


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def simulate_whatif_equity(
    outcomes: Sequence[SignalTradeOutcome],
    *,
    initial_capital_rub: float = 300_000.0,
    days: int = 14,
    fee_pct: float = ROUND_TRIP_FEE_PCT,
    position_fraction: float = 0.25,
) -> EquityCurveData:
    """Simulate compounding equity trading a fixed fraction per signal with realistic MOEX fees."""
    equity = max(10_000.0, initial_capital_rub)
    values = [equity]
    labels = ["Старт"]
    peak = equity
    max_dd_pct = 0.0
    wins = 0
    best: SignalTradeOutcome | None = None
    worst: SignalTradeOutcome | None = None

    for idx, o in enumerate(outcomes, start=1):
        net_pct = o.return_pct - fee_pct
        pnl_rub = equity * position_fraction * (net_pct / 100.0)
        equity = max(1.0, equity + pnl_rub)
        values.append(round(equity, 2))
        labels.append(o.label or f"#{idx}")
        if net_pct > 0:
            wins += 1
        peak = max(peak, equity)
        dd = ((equity - peak) / peak) * 100.0 if peak > 0 else 0.0
        max_dd_pct = min(max_dd_pct, dd)
        if best is None or o.return_pct > best.return_pct:
            best = o
        if worst is None or o.return_pct < worst.return_pct:
            worst = o

    total_ret = ((equity - initial_capital_rub) / initial_capital_rub) * 100.0 if initial_capital_rub > 0 else 0.0
    win_rate = (wins / len(outcomes)) * 100.0 if outcomes else 0.0
    stats = (
        ("Итог", f"{equity:,.0f} ₽".replace(",", " ")),
        ("Доход", _fmt_pct_1(total_ret)),
        ("Win Rate", f"{win_rate:.0f}% ({len(outcomes)})"),
        ("Макс. просадка", f"{max_dd_pct:.1f}%"),
    )
    return EquityCurveData(
        title=f"What-If: {initial_capital_rub:,.0f} ₽ за {days} дн.".replace(",", " "),
        subtitle=f"Аллокация {int(position_fraction * 100)}% на сигнал · комиссия {fee_pct:.2f}% круг",
        labels=tuple(labels),
        values=tuple(values),
        unit="₽",
        summary_stats=stats,
        best_line=f"Лучший: {best.ticker} {_fmt_pct_2(best.return_pct)}" if best else "",
        worst_line=f"Худший: {worst.ticker} {_fmt_pct_2(worst.return_pct)}" if worst else "",
    )

"""Pure domain models and HTML formatter for /stats signal type performance leaderboard."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru

if TYPE_CHECKING:
    from collections.abc import Sequence


@dataclass(frozen=True, slots=True)
class SignalTypeStatRow:
    signal_type: str
    count: int
    positive_count: int
    win_rate_pct: float
    avg_return_pct: float
    best_return_pct: float
    best_ticker: str


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_signal_stats_html(rows: Sequence[SignalTypeStatRow], *, days: int = 7) -> str:
    if not rows:
        return (
            f"<b>📊 Результативность сигналов за {days} дн.</b>\n"
            "• Оценённых торговых сигналов за этот период пока нет."
        )
    total_n = sum(r.count for r in rows)
    total_pos = sum(r.positive_count for r in rows)
    overall_wr = (total_pos / total_n) * 100.0 if total_n > 0 else 0.0
    cum_pct = sum(r.avg_return_pct * r.count for r in rows)

    lines = [
        f"<b>📊 Результативность сигналов за {days} дн.</b>",
        f"Оценено: <code>{total_n}</code> · В плюс: <b>{overall_wr:.0f}%</b> ({total_pos}/{total_n}) · Сумма: <b>{_fmt_pct_2(cum_pct)}</b>",
        "",
    ]
    for i, r in enumerate(rows[:10], start=1):
        lbl = html.escape(signal_type_label_ru(r.signal_type))
        best_t = html.escape(r.best_ticker)
        lines.append(
            f"{i}. <b>{lbl}</b>\n"
            f"   n={r.count} · в плюс {r.win_rate_pct:.0f}% · ср. <b>{_fmt_pct_2(r.avg_return_pct)}</b> "
            f"(лучший: {best_t} {_fmt_pct_2(r.best_return_pct)})"
        )
    return "\n".join(lines)

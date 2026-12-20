"""Pure formatter for top signal-quality tickers leaderboard (/toptickers)."""

from __future__ import annotations

from dataclasses import dataclass
import html
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


@dataclass(frozen=True, slots=True)
class TickerSignalStatRow:
    ticker: str
    count: int
    win_rate_pct: float
    avg_return_pct: float
    best_return_pct: float


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_top_tickers_html(
    rows: Sequence[TickerSignalStatRow],
    *,
    days: int = 14,
) -> str:
    """Format MOEX top (and weakest) tickers by evaluated signal performance."""
    win_days = max(1, min(90, int(days)))
    header = f"🏆 <b>Лучшие тикеры по сигналам ({win_days} дн.)</b>"
    if not rows:
        return (
            f"{header}\n"
            "• За выбранный период недостаточно оценённых сигналов (нужно от 3 на тикер)."
        )

    ordered = sorted(
        rows,
        key=lambda r: (r.win_rate_pct, r.avg_return_pct, r.count),
        reverse=True,
    )
    medals = ("🥇", "🥈", "🥉")
    lines = [header, "<b>Топ инструментов:</b>"]
    for idx, row in enumerate(ordered[:8]):
        rank = medals[idx] if idx < 3 else f"{idx + 1}."
        ticker = html.escape(row.ticker)
        lines.append(
            f"{rank} <code>{ticker}</code> — <b>{row.win_rate_pct:.0f}%</b> в плюс · "
            f"ср. <code>{_fmt_pct_2(row.avg_return_pct)}</code> · "
            f"лучший <code>{_fmt_pct_2(row.best_return_pct)}</code> (n={row.count})"
        )

    if len(ordered) >= 10:
        weakest = sorted(
            ordered,
            key=lambda r: (r.win_rate_pct, r.avg_return_pct, -r.count),
        )[:3]
        lines.append("")
        lines.append("<b>Слабые по отработке (осторожно):</b>")
        for row in weakest:
            ticker = html.escape(row.ticker)
            lines.append(
                f"• <code>{ticker}</code> — {row.win_rate_pct:.0f}% в плюс · "
                f"ср. <code>{_fmt_pct_2(row.avg_return_pct)}</code> (n={row.count})"
            )

    lines.append("")
    lines.append("<i>Нажмите кнопку ниже, чтобы открыть график топ-тикера.</i>")
    return "\n".join(lines)

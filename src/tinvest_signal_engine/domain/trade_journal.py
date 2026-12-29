"""Pure domain models for personal trade journal (/journal) and anti-tilt discipline guard."""

from __future__ import annotations

import html
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.text_utils import format_score_bar_html

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

logger = logging.getLogger(__name__)

MAX_JOURNAL_TRADES = 200


@dataclass(frozen=True, slots=True)
class ClosedTrade:
    ticker: str
    side: str  # long | short
    entry_price: float
    exit_price: float
    pnl_pct: float
    opened_at: str
    closed_at: str
    note: str = ""

    def to_dict(self) -> dict[str, object]:
        return {
            "ticker": self.ticker,
            "side": self.side,
            "entry_price": self.entry_price,
            "exit_price": self.exit_price,
            "pnl_pct": self.pnl_pct,
            "opened_at": self.opened_at,
            "closed_at": self.closed_at,
            "note": self.note,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> ClosedTrade:
        return cls(
            ticker=str(data["ticker"]).upper(),
            side=str(data["side"]).lower(),
            entry_price=float(data["entry_price"]),  # type: ignore[arg-type]
            exit_price=float(data["exit_price"]),  # type: ignore[arg-type]
            pnl_pct=float(data["pnl_pct"]),  # type: ignore[arg-type]
            opened_at=str(data.get("opened_at") or ""),
            closed_at=str(data.get("closed_at") or ""),
            note=str(data.get("note") or ""),
        )


def build_closed_trade(
    *,
    ticker: str,
    side: str,
    entry_price: float,
    exit_price: float,
    opened_at: str,
    closed_at: datetime | None = None,
    note: str = "",
) -> ClosedTrade:
    sign = 1.0 if side.lower() == "long" else -1.0
    pnl_pct = ((exit_price - entry_price) / entry_price) * 100.0 * sign if entry_price > 0 else 0.0
    return ClosedTrade(
        ticker=ticker.upper(),
        side=side.lower(),
        entry_price=entry_price,
        exit_price=exit_price,
        pnl_pct=round(pnl_pct, 3),
        opened_at=opened_at,
        closed_at=(closed_at or datetime.now(tz=UTC)).isoformat(),
        note=note[:80],
    )


def detect_anti_tilt_warning(
    trades: Sequence[ClosedTrade],
    *,
    now: datetime | None = None,
    streak_threshold: int = 3,
) -> str | None:
    """Return soft anti-tilt reminder if user closed >=3 consecutive losing trades today (UTC/MSK)."""
    ref = now or datetime.now(tz=UTC)
    cutoff = ref - timedelta(hours=18)
    recent: list[ClosedTrade] = []
    for t in trades:
        try:
            dt = datetime.fromisoformat(t.closed_at)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            if dt >= cutoff:
                recent.append(t)
        except (ValueError, TypeError) as exc:
            logger.debug("Skipping closed trade with unparseable closed_at: %s", exc)
            continue
    if len(recent) < streak_threshold:
        return None
    tail = recent[-streak_threshold:]
    if all(t.pnl_pct < 0 for t in tail):
        n_abs = abs(streak_threshold)
        word = (
            "убыточное закрытие"
            if n_abs % 10 == 1 and n_abs % 100 != 11
            else (
                "убыточных закрытия"
                if 2 <= n_abs % 10 <= 4 and not (12 <= n_abs % 100 <= 14)
                else "убыточных закрытий"
            )
        )
        return f"🧘 Анти-тильт: {streak_threshold} {word} подряд — сделайте паузу или снизьте риск."
    return None


def compute_journal_stats(
    trades: Sequence[ClosedTrade],
    *,
    days: int = 30,
    now: datetime | None = None,
) -> dict[str, object]:
    ref = now or datetime.now(tz=UTC)
    cutoff = ref - timedelta(days=max(1, days))
    filtered: list[ClosedTrade] = []
    for t in trades:
        try:
            dt = datetime.fromisoformat(t.closed_at)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            if dt >= cutoff:
                filtered.append(t)
        except (ValueError, TypeError):
            filtered.append(t)
    if not filtered:
        return {"count": 0, "trades": []}
    wins = [t.pnl_pct for t in filtered if t.pnl_pct > 0]
    losses = [t.pnl_pct for t in filtered if t.pnl_pct < 0]
    gross_win = sum(wins)
    gross_loss = abs(sum(losses))
    pf = (gross_win / gross_loss) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)
    best = max(filtered, key=lambda t: t.pnl_pct)
    worst = min(filtered, key=lambda t: t.pnl_pct)
    return {
        "count": len(filtered),
        "win_rate": (len(wins) / len(filtered)) * 100.0,
        "total_pct": sum(t.pnl_pct for t in filtered),
        "profit_factor": pf,
        "avg_win": (gross_win / len(wins)) if wins else 0.0,
        "avg_loss": (-gross_loss / len(losses)) if losses else 0.0,
        "best": best,
        "worst": worst,
        "trades": filtered,
    }


def _fmt_pct_2(val: float) -> str:
    """Format percentage with 2 decimals, avoiding signed negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_journal_html(
    trades: Sequence[ClosedTrade],
    *,
    days: int = 30,
    now: datetime | None = None,
) -> str:
    stats = compute_journal_stats(trades, days=days, now=now)
    cnt = int(stats["count"])  # type: ignore[arg-type]
    if cnt == 0:
        return (
            f"<b>📓 Дневник сделок ({days} дн.)</b>\n\n"
            "• Закрытых сделок пока нет.\n"
            "• Когда вы закрываете позицию через <code>/pos close SBER [цена]</code>, она автоматически попадает сюда."
        )
    best: ClosedTrade = stats["best"]  # type: ignore[assignment]
    worst: ClosedTrade = stats["worst"]  # type: ignore[assignment]
    win_rate = float(stats["win_rate"])  # type: ignore[arg-type]
    lines = [
        f"<b>📓 Дневник сделок ({days} дн.)</b>",
        "",
        f"• Сделок: <code>{cnt}</code> · Win rate: {format_score_bar_html(win_rate, width=8)} <code>{win_rate:.0f}%</code>",
        f"• Суммарно: <b>{_fmt_pct_2(float(stats['total_pct']))}</b> · Profit Factor: <code>{float(stats['profit_factor']):.2f}</code>",  # type: ignore[arg-type]
        f"• Ср. плюс: <code>{_fmt_pct_2(float(stats['avg_win']))}</code> · Ср. минус: <code>{_fmt_pct_2(float(stats['avg_loss']))}</code>",  # type: ignore[arg-type]
        f"• Лучшая: <b>{html.escape(best.ticker)}</b> ({_fmt_pct_2(best.pnl_pct)}) · Худшая: <b>{html.escape(worst.ticker)}</b> ({_fmt_pct_2(worst.pnl_pct)})",
    ]
    warn = detect_anti_tilt_warning(trades, now=now)
    if warn:
        lines.append(f"\n{warn}")
    return "\n".join(lines)

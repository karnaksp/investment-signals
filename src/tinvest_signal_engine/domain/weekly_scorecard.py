"""Pure domain model for personal /week scorecard card."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class WeeklyScorecardData:
    user_name: str
    period_label: str
    journal_trades: int
    journal_win_rate_pct: float
    journal_total_pct: float
    paper_equity_rub: float
    paper_return_pct: float
    paper_rank_label: str
    game_points: int
    quiz_accuracy_pct: float
    bet_streak: int
    active_alerts: int
    watchlist_count: int
    verdict_line: str


def build_weekly_verdict(
    *,
    journal_trades: int,
    journal_win_rate_pct: float,
    journal_total_pct: float,
    paper_return_pct: float = 0.0,
    game_points: int = 0,
) -> str:
    del paper_return_pct, game_points
    if journal_trades >= 3 and journal_total_pct > 0:
        return f"Сильная неделя: {journal_win_rate_pct:.0f}% сделок в плюс — держите дисциплину и объём."
    if journal_trades >= 3 and journal_total_pct < 0:
        return "Минусовая неделя — разберите худшие входы в /journal и снизьте риск на старт новой недели."
    if journal_trades > 0:
        return f"Зафиксировано сделок: {journal_trades} (винрейт {journal_win_rate_pct:.0f}%). Продолжайте вести /journal."
    return "Спокойная неделя: подключите портфель через /connect или добавьте тикеры в /watch."

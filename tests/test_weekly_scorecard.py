"""Unit tests for Stage 14 personal weekly scorecard (/week)."""

from __future__ import annotations

from tinvest_signal_engine.adapters.visual_cards import render_weekly_scorecard_png
from tinvest_signal_engine.domain.weekly_scorecard import (
    WeeklyScorecardData,
    build_weekly_verdict,
)


def test_weekly_scorecard_verdict_and_png() -> None:
    v = build_weekly_verdict(
        journal_trades=5,
        journal_win_rate_pct=60.0,
        journal_total_pct=3.4,
        paper_return_pct=1.8,
        game_points=12,
    )
    assert "Сильная неделя" in v

    card = WeeklyScorecardData(
        user_name="Dmitry",
        period_label="12.12 – 19.12.2026",
        journal_trades=5,
        journal_win_rate_pct=60.0,
        journal_total_pct=3.4,
        paper_equity_rub=1_018_000.0,
        paper_return_pct=1.8,
        paper_rank_label="место 1/3 в Paper",
        game_points=12,
        quiz_accuracy_pct=83.0,
        bet_streak=2,
        active_alerts=3,
        watchlist_count=6,
        verdict_line=v,
    )
    png = render_weekly_scorecard_png(card)
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png) > 10_000

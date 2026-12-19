"""Tests for /toptickers leaderboard formatter."""

from __future__ import annotations

from tinvest_signal_engine.domain.top_tickers_view import (
    TickerSignalStatRow,
    format_top_tickers_html,
)


def test_top_tickers_empty_state() -> None:
    out = format_top_tickers_html([], days=14)
    assert "14 дн." in out
    assert "недостаточно" in out


def test_top_tickers_ranking_and_weak_section() -> None:
    rows = [
        TickerSignalStatRow(f"T{i}", count=3 + i, win_rate_pct=30.0 + i * 6.0, avg_return_pct=-0.2 + i * 0.05, best_return_pct=0.5 + i * 0.1)
        for i in range(11)
    ]
    out = format_top_tickers_html(rows, days=30)
    assert "30 дн." in out
    assert "🥇 <code>T10</code>" in out
    assert "🥈 <code>T9</code>" in out
    assert "Слабые по отработке" in out
    assert "<code>T0</code>" in out


def test_top_tickers_clamps_days() -> None:
    assert "90 дн." in format_top_tickers_html([], days=500)
    assert "1 дн." in format_top_tickers_html([], days=0)

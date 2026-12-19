"""Unit tests for Stage 28 /stats signal type performance leaderboard."""

from __future__ import annotations

from tinvest_signal_engine.domain.signal_stats_view import (
    SignalTypeStatRow,
    format_signal_stats_html,
)


def test_format_signal_stats_html_full_and_empty() -> None:
    empty = format_signal_stats_html((), days=7)
    assert "пока нет" in empty

    rows = (
        SignalTypeStatRow("pdh_sweep_short", 5, 4, 80.0, 0.92, 2.15, "SBER"),
        SignalTypeStatRow("volume_spike", 10, 6, 60.0, 0.35, 1.40, "GAZP"),
    )
    out = format_signal_stats_html(rows, days=14)
    assert "14 дн." in out
    assert "Оценено: <code>15</code>" in out
    assert "Снятие максимума дня PDH (шорт)" in out
    assert "SBER +2.15%" in out
    assert "Всплеск объёма" in out

"""Unit tests for Stage 48 /kelly Kelly Criterion & half-Kelly risk sizer."""

from __future__ import annotations

from tinvest_signal_engine.domain.kelly_calculator import (
    compute_kelly,
    format_kelly_html,
    format_kelly_usage_html,
)


def test_compute_kelly_positive_negative_and_caps() -> None:
    pos = compute_kelly(win_rate_pct=55.0, avg_win_pct=2.0, avg_loss_pct=1.0, source_label="Тест")
    assert pos is not None
    assert abs(pos.payoff_ratio - 2.0) < 1e-6
    assert abs(pos.full_kelly_pct - 32.5) < 1e-6
    assert abs(pos.half_kelly_pct - 16.25) < 1e-6
    assert abs(pos.quarter_kelly_pct - 8.125) < 1e-6
    assert pos.expectancy_pct > 0
    out = format_kelly_html(pos)
    assert "Тест" in out
    assert "1/2 Келли" in out
    assert "R:R = 2.00" in out

    # Huge edge caps half_kelly at 25 and quarter_kelly at 15
    big = compute_kelly(win_rate_pct=90.0, avg_win_pct=5.0, avg_loss_pct=1.0)
    assert big is not None
    assert big.half_kelly_pct == 25.0
    assert big.quarter_kelly_pct == 15.0

    # Negative expectancy clamps recommended risk to 0
    neg = compute_kelly(win_rate_pct=30.0, avg_win_pct=1.0, avg_loss_pct=2.0)
    assert neg is not None
    assert neg.expectancy_pct < 0
    assert neg.half_kelly_pct == 0.0
    assert "Отрицательное" in neg.verdict_ru

    assert compute_kelly(win_rate_pct=0.0, avg_win_pct=2.0, avg_loss_pct=1.0) is None
    assert compute_kelly(win_rate_pct=100.0, avg_win_pct=2.0, avg_loss_pct=1.0) is None
    assert compute_kelly(win_rate_pct=50.0, avg_win_pct=0.0, avg_loss_pct=1.0) is None
    assert "/kelly" in format_kelly_usage_html()

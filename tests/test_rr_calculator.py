"""Tests for pure Risk:Reward (R:R) & breakeven win-rate calculator."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.rr_calculator import (
    compute_risk_reward,
    format_rr_html,
    format_rr_usage_html,
)


def test_long_rr_two_to_one() -> None:
    res = compute_risk_reward(270.0, 264.0, 282.0, label="sber")
    assert res.direction == "long"
    assert res.label == "SBER"
    assert abs(res.risk_abs - 6.0) < 1e-6
    assert abs(res.reward_abs - 12.0) < 1e-6
    assert abs(res.rr_ratio - 2.0) < 1e-6
    assert abs(res.breakeven_win_rate_pct - (100.0 / 3.0)) < 1e-6
    assert abs(res.ev_at_40_r - 0.2) < 1e-6
    assert abs(res.ev_at_50_r - 0.5) < 1e-6
    assert abs(res.ev_at_60_r - 0.8) < 1e-6
    assert "2R" in res.quality_label


def test_short_rr_three_to_one() -> None:
    res = compute_risk_reward(100.0, 105.0, 85.0)
    assert res.direction == "short"
    assert abs(res.rr_ratio - 3.0) < 1e-6
    assert abs(res.breakeven_win_rate_pct - 25.0) < 1e-6
    assert "3R" in res.quality_label


def test_rr_weak_ratio_label() -> None:
    res = compute_risk_reward(100.0, 90.0, 110.0)
    assert abs(res.rr_ratio - 1.0) < 1e-6
    assert abs(res.breakeven_win_rate_pct - 50.0) < 1e-6
    assert "Слабое" in res.quality_label


@pytest.mark.parametrize(
    ("entry", "stop", "target"),
    [
        (0.0, 90.0, 110.0),
        (100.0, -5.0, 110.0),
        (100.0, 100.0, 110.0),
        (100.0, 105.0, 110.0),
        (100.0, 90.0, 95.0),
    ],
)
def test_invalid_levels_raise(entry: float, stop: float, target: float) -> None:
    with pytest.raises(ValueError, match=r"больше нуля|по разные стороны"):
        compute_risk_reward(entry, stop, target)


def test_rr_html_contains_russian_labels() -> None:
    html_out = format_rr_html(compute_risk_reward(270.0, 264.0, 288.0, label="SBER"))
    assert "SBER" in html_out
    assert "ЛОНГ" in html_out
    assert "1 : 3.00" in html_out
    assert "25.0%" in html_out
    assert "/rr" in format_rr_usage_html()

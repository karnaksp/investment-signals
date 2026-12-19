"""Batch 85 (Stage 350 Grand Milestone) tests: front-month /movers HTML and consistent /pivot decimals."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.adapters.visual_cards import render_pivot_levels_png
from tinvest_signal_engine.domain.chart_models import format_movers_command_html
from tinvest_signal_engine.domain.pivot_levels import (
    _fmt_price,
    compute_pivot_levels,
    format_pivot_levels_html,
)


def test_format_movers_command_html_filters_far_month_and_zero_safe_pct() -> None:
    prices = {
        "SIH7_SPBFUT": {"last": 85000.0, "change_pct": 1.2, "change_5m_pct": 0.1},
        "SIU7_SPBFUT": {"last": 90000.0, "change_pct": 9.9, "change_5m_pct": 5.0},
        "NGZ6_SPBFUT": {"last": 3.57, "change_pct": -0.001, "change_5m_pct": 0.0},
        "NGF7_SPBFUT": {"last": 4.10, "change_pct": -8.8, "change_5m_pct": -4.0},
        "SBER_TQBR": {"last": 270.5, "change_pct": 0.5, "change_5m_pct": 0.06},
    }
    html_out = format_movers_command_html(prices)
    assert "SIH7" in html_out
    assert "NGZ6" in html_out
    assert "SBER" in html_out
    assert "SIU7" not in html_out
    assert "NGF7" not in html_out
    assert "-0.00%" not in html_out
    assert "0.00%" in html_out


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (89.0, "89.00"),
        (89.86, "89.86"),
        (3747.15, "3 747.15"),
        (3.571, "3.571"),
        (3.0, "3.00"),
    ],
)
def test_pivot_fmt_price_consistent_decimals(value: float, expected: str) -> None:
    assert _fmt_price(value) == expected


def test_pivot_html_and_png_zero_safe_and_prev_session_copy() -> None:
    res = compute_pivot_levels("BMF7", pdh=90.72, pdl=88.53, prev_close=90.33, last_price=89.86)
    html_out = format_pivot_levels_html(res)
    assert "89.00" in html_out
    assert "База пред. сессии:" in html_out
    assert "База вчера" not in html_out
    assert "-0.00%" not in html_out
    assert "0.00%" in html_out

    png = render_pivot_levels_png(res, updated_label="22:25 МСК")
    assert png.startswith(b"\x89PNG")

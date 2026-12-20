"""Batch 140 tests: /bond LQDT benchmark, /kelly Russian label, & /margin monthly own-capital drag."""

from __future__ import annotations

from tinvest_signal_engine.domain.bond_calculator import (
    compute_bond_yield,
    format_bond_yield_html,
)
from tinvest_signal_engine.domain.kelly_calculator import (
    compute_kelly,
    format_kelly_html,
)
from tinvest_signal_engine.domain.margin_calculator import (
    compute_margin_carry,
    format_margin_carry_html,
)


def test_bond_yield_html_includes_lqdt_benchmark_spread() -> None:
    res = compute_bond_yield(72.5, 75.0, 5.0)
    default_html = format_bond_yield_html(res)
    assert "К LQDT (" in default_html
    assert "п.п." in default_html
    assert "+" in default_html

    below_html = format_bond_yield_html(res, lqdt_net_pct=25.0)
    assert "К LQDT (25.00% чистыми):" in below_html
    assert "-" in below_html

    neutral_html = format_bond_yield_html(res, lqdt_net_pct=res.ytm_net_pct)
    assert "<b>0.00 п.п.</b>" in neutral_html
    assert "-0.00" not in neutral_html


def test_kelly_html_uses_russian_label() -> None:
    res = compute_kelly(win_rate_pct=55.0, avg_win_pct=2.0, avg_loss_pct=1.0)
    assert res is not None
    html_out = format_kelly_html(res)
    assert "в плюс 55.0%" in html_out
    assert "win " not in html_out


def test_margin_carry_html_shows_monthly_capital_drag() -> None:
    res = compute_margin_carry(notional_rub=600_000.0, leverage=3.0, annual_rate_pct=22.0)
    assert res is not None
    expected_monthly = (res.monthly_cost_rub / res.own_capital_rub) * 100.0
    html_out = format_margin_carry_html(res)
    assert "%/день" in html_out
    assert f"~{expected_monthly:.2f}%/мес." in html_out

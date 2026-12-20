"""Unit tests for Stage 44 /margin MOEX margin carry-cost calculator."""

from __future__ import annotations

from tinvest_signal_engine.domain.margin_calculator import (
    compute_margin_carry,
    format_margin_carry_html,
    format_margin_usage_html,
)


def test_compute_margin_carry_and_guards() -> None:
    res = compute_margin_carry(notional_rub=500_000.0, leverage=2.0, annual_rate_pct=22.0)
    assert res is not None
    assert res.own_capital_rub == 250_000.0
    assert res.borrowed_rub == 250_000.0
    assert abs(res.daily_cost_rub - (250_000.0 * 0.22 / 365.0)) < 1e-6
    assert abs(res.approx_margin_call_drop_pct - (100.0 / 3.0)) < 0.05
    out = format_margin_carry_html(res)
    assert "500 000 ₽" in out
    assert "маржин-колла" in out

    res3 = compute_margin_carry(notional_rub=300_000.0, leverage=3.0, annual_rate_pct=20.0)
    assert res3 is not None
    assert res3.approx_margin_call_drop_pct < res.approx_margin_call_drop_pct

    assert compute_margin_carry(notional_rub=100_000.0, leverage=1.0) is None
    assert compute_margin_carry(notional_rub=100_000.0, leverage=25.0) is None
    assert compute_margin_carry(notional_rub=-100.0, leverage=2.0) is None
    assert "/margin" in format_margin_usage_html()

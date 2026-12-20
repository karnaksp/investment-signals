"""Unit tests for Stage 49 /compound compounding and drawdown-recovery calculator."""

from __future__ import annotations

from tinvest_signal_engine.domain.compound_calculator import (
    compute_compound_growth,
    compute_drawdown_recovery_pct,
    format_compound_html,
    format_compound_usage_html,
    format_drawdown_recovery_html,
)


def test_compound_growth_and_drawdown_recovery() -> None:
    res = compute_compound_growth(start_rub=500_000.0, monthly_pct=5.0, months=12)
    assert res is not None
    expected = 500_000.0 * (1.05 ** 12)
    assert abs(res.final_rub - expected) < 1e-3
    assert res.net_after_ndfl_rub < res.final_rub
    assert res.milestones[-1].month == 12
    out = format_compound_html(res)
    assert "500 000 ₽" in out
    assert "12 мес." in out

    rec20 = compute_drawdown_recovery_pct(-20.0)
    assert rec20 is not None
    assert abs(rec20 - 25.0) < 1e-6
    rec50 = compute_drawdown_recovery_pct(50.0)
    assert rec50 is not None
    assert abs(rec50 - 100.0) < 1e-6
    assert "+25.0%" in format_drawdown_recovery_html(-20.0, rec20)

    assert compute_drawdown_recovery_pct(0.0) is None
    assert compute_drawdown_recovery_pct(99.5) is None
    assert compute_compound_growth(start_rub=0.0, monthly_pct=5.0, months=12) is None
    assert compute_compound_growth(start_rub=100_000.0, monthly_pct=5.0, months=200) is None
    assert "/compound" in format_compound_usage_html()

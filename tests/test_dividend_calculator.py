"""Unit tests for Stage 43 /div MOEX dividend yield and gap calculator."""

from __future__ import annotations

from tinvest_signal_engine.domain.dividend_calculator import (
    compute_dividend_math,
    format_div_usage_html,
    format_dividend_math_html,
)


def test_compute_dividend_math_and_guards() -> None:
    res = compute_dividend_math(label="SBER", price=270.0, div_rub=34.8, qty=100)
    assert res is not None
    assert abs(res.gross_yield_pct - (34.8 / 270.0 * 100.0)) < 1e-6
    assert abs(res.net_div_rub - (34.8 * 0.87)) < 1e-6
    assert res.expected_gap_price < 270.0
    assert res.gap_recovery_pct > res.net_yield_pct
    assert res.net_payout_rub is not None
    assert abs(res.net_payout_rub - 34.8 * 0.87 * 100) < 1e-4

    out = format_dividend_math_html(res)
    assert "SBER" in out
    assert "100 шт." in out
    assert "дивгэп" in out

    assert compute_dividend_math(label="X", price=0.0, div_rub=10.0) is None
    assert compute_dividend_math(label="X", price=100.0, div_rub=120.0) is None
    assert compute_dividend_math(label="X", price=100.0, div_rub=0.0) is None
    assert "/div SBER" in format_div_usage_html()

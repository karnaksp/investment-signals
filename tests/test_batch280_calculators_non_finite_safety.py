"""Batch 280 tests: NaN and Inf safety guards across all 6 MOEX domain calculators."""

from __future__ import annotations

import math

import pytest

from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield
from tinvest_signal_engine.domain.compound_calculator import (
    compute_compound_growth,
    compute_drawdown_recovery_pct,
)
from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math
from tinvest_signal_engine.domain.margin_calculator import compute_margin_carry
from tinvest_signal_engine.domain.moex_fee_calculator import compute_moex_fee_breakdown
from tinvest_signal_engine.domain.trade_math import (
    compute_average_entry,
    compute_trade_pnl,
)


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_margin_fee_compound_div_trade_math_reject_non_finite(bad: float) -> None:
    assert compute_margin_carry(notional_rub=bad, leverage=2.0) is None
    assert compute_margin_carry(notional_rub=100_000.0, leverage=bad) is None
    assert compute_margin_carry(notional_rub=100_000.0, leverage=2.0, annual_rate_pct=bad) is None

    assert compute_moex_fee_breakdown(label="SBER", entry_price=bad, qty=10.0) is None
    assert compute_moex_fee_breakdown(label="SBER", entry_price=270.0, qty=bad) is None
    assert (
        compute_moex_fee_breakdown(
            label="SBER",
            entry_price=270.0,
            qty=10.0,
            commission_pct_per_side=bad,
        )
        is None
    )
    assert (
        compute_moex_fee_breakdown(label="SBER", entry_price=270.0, qty=10.0, ndfl_pct=bad) is None
    )

    assert compute_drawdown_recovery_pct(bad) is None
    assert compute_compound_growth(start_rub=bad, monthly_pct=3.0, months=12) is None
    assert compute_compound_growth(start_rub=100_000.0, monthly_pct=bad, months=12) is None
    assert compute_compound_growth(start_rub=100_000.0, monthly_pct=3.0, months=12, ndfl_pct=bad) is None

    assert compute_dividend_math(label="SBER", price=bad, div_rub=35.0) is None
    assert compute_dividend_math(label="SBER", price=270.0, div_rub=bad) is None
    assert compute_dividend_math(label="SBER", price=270.0, div_rub=35.0, qty=bad) is None
    assert compute_dividend_math(label="SBER", price=270.0, div_rub=35.0, ndfl_pct=bad) is None

    assert compute_average_entry([(bad, 10.0), (270.0, 10.0)]) is None
    assert compute_average_entry([(270.0, bad), (270.0, 10.0)]) is None

    assert compute_trade_pnl(entry_price=bad, exit_price=280.0, qty=10.0) is None
    assert compute_trade_pnl(entry_price=270.0, exit_price=bad, qty=10.0) is None
    assert compute_trade_pnl(entry_price=270.0, exit_price=280.0, qty=bad) is None
    assert (
        compute_trade_pnl(
            entry_price=270.0,
            exit_price=280.0,
            qty=10.0,
            commission_pct_per_side=bad,
        )
        is None
    )
    assert compute_trade_pnl(entry_price=270.0, exit_price=280.0, qty=10.0, ndfl_pct=bad) is None


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_bond_yield_rejects_non_finite_coupon_and_face_value(bad: float) -> None:
    with pytest.raises(ValueError, match="купон"):
        compute_bond_yield(85.0, bad, 3.0)
    with pytest.raises(ValueError, match="Номинал"):
        compute_bond_yield(85.0, 120.0, 3.0, face_value_rub=bad)
    with pytest.raises(ValueError, match="Цена"):
        compute_bond_yield(bad, 120.0, 3.0)
    with pytest.raises(ValueError, match="Срок"):
        compute_bond_yield(85.0, 120.0, bad)

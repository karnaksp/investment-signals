"""Tests for MOEX OFZ & corporate bond YTM calculator."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.bond_calculator import (
    compute_bond_yield,
    format_bond_usage_html,
    format_bond_yield_html,
)


def test_par_bond_annual_coupon_matches_ytm() -> None:
    res = compute_bond_yield(100.0, 120.0, 3.0, coupons_per_year=1)
    assert abs(res.current_yield_pct - 12.0) < 1e-6
    assert abs(res.ytm_gross_pct - 12.0) < 0.05
    assert res.ytm_net_pct < res.ytm_gross_pct


def test_discount_ofz_has_ytm_above_current_yield() -> None:
    res = compute_bond_yield(70.0, 75.0, 5.0, coupons_per_year=2)
    assert res.ytm_gross_pct > res.current_yield_pct > 10.0
    assert res.capital_gain_rub == pytest.approx(300.0)
    assert res.ytm_net_pct < res.ytm_gross_pct
    assert res.total_net_profit_rub > 0


def test_premium_bond_has_ytm_below_current_yield() -> None:
    res = compute_bond_yield(105.0, 180.0, 2.0, coupons_per_year=2)
    assert res.ytm_gross_pct < res.current_yield_pct
    assert res.capital_gain_rub == pytest.approx(-50.0)


@pytest.mark.parametrize(
    ("price", "coupon", "years", "freq"),
    [
        (0.5, 100.0, 3.0, 2),
        (300.0, 100.0, 3.0, 2),
        (90.0, -10.0, 3.0, 2),
        (90.0, 100.0, 0.01, 2),
        (90.0, 100.0, 3.0, 0),
    ],
)
def test_invalid_bond_inputs_raise(price: float, coupon: float, years: float, freq: int) -> None:
    with pytest.raises(ValueError, match=r"Цена|купон|Срок|Число купонов|Номинал"):
        compute_bond_yield(price, coupon, years, coupons_per_year=freq)


def test_bond_html_formatting() -> None:
    out = format_bond_yield_html(compute_bond_yield(72.5, 75.0, 5.0))
    assert "ОФЗ" in out
    assert "YTM" in out
    assert "/bond" in format_bond_usage_html()

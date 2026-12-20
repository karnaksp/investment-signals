"""Tests for Russian progressive NDFL (13%/15%) & loss-offset calculator."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.ru_tax_calculator import (
    compute_ru_investment_tax,
    format_ru_tax_html,
    format_ru_tax_usage_html,
)


def test_tax_below_threshold_is_flat_13_pct() -> None:
    res = compute_ru_investment_tax(1_000_000.0)
    assert abs(res.tax_13_rub - 130_000.0) < 1e-6
    assert res.tax_15_rub == 0.0
    assert abs(res.total_tax_rub - 130_000.0) < 1e-6
    assert abs(res.net_profit_rub - 870_000.0) < 1e-6
    assert abs(res.effective_rate_pct - 13.0) < 1e-6


def test_tax_progressive_split_above_2_4m() -> None:
    res = compute_ru_investment_tax(3_400_000.0)
    assert abs(res.tax_13_rub - 312_000.0) < 1e-6
    assert abs(res.tax_15_rub - 150_000.0) < 1e-6
    assert abs(res.total_tax_rub - 462_000.0) < 1e-6
    assert abs(res.net_profit_rub - 2_938_000.0) < 1e-6


def test_loss_offset_reduces_tax_and_tracks_savings() -> None:
    res = compute_ru_investment_tax(3_400_000.0, loss_offset_rub=1_400_000.0)
    assert abs(res.taxable_base_rub - 2_000_000.0) < 1e-6
    assert abs(res.tax_13_rub - 260_000.0) < 1e-6
    assert res.tax_15_rub == 0.0
    assert abs(res.tax_saved_by_loss_rub - 202_000.0) < 1e-6


def test_loss_exceeding_profit_yields_zero_tax() -> None:
    res = compute_ru_investment_tax(200_000.0, loss_offset_rub=500_000.0)
    assert res.taxable_base_rub == 0.0
    assert res.total_tax_rub == 0.0
    assert abs(res.net_profit_rub - 200_000.0) < 1e-6


def test_negative_inputs_raise() -> None:
    with pytest.raises(ValueError, match="Прибыль должна быть неотрицательным числом"):
        compute_ru_investment_tax(-1.0)
    with pytest.raises(ValueError, match="Сальдируемый убыток не может быть отрицательным"):
        compute_ru_investment_tax(100_000.0, loss_offset_rub=-5.0)


def test_ru_tax_html_formatting() -> None:
    out = format_ru_tax_html(compute_ru_investment_tax(3_400_000.0, loss_offset_rub=500_000.0))
    assert "НДФЛ" in out
    assert "Экономия от сальдирования" in out
    assert "/tax" in format_ru_tax_usage_html()

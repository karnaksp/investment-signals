"""Tests for classic floor Pivot Points calculator."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.pivot_levels import (
    compute_pivot_levels,
    format_pivot_levels_html,
    format_pivot_usage_html,
)


def test_pivot_formulas_and_zones() -> None:
    res = compute_pivot_levels("SBER_TQBR", pdh=280.0, pdl=260.0, prev_close=270.0, last_price=275.0)
    assert res.ticker == "SBER"
    assert res.pivot == pytest.approx(270.0)
    assert res.r1 == pytest.approx(280.0)
    assert res.r2 == pytest.approx(290.0)
    assert res.s1 == pytest.approx(260.0)
    assert res.s2 == pytest.approx(250.0)
    assert "Pivot и R1" in res.zone_label_ru


def test_pivot_extreme_zones() -> None:
    high = compute_pivot_levels("GAZP", pdh=130.0, pdl=120.0, prev_close=125.0, last_price=140.0)
    assert "Выше R2" in high.zone_label_ru
    low = compute_pivot_levels("GAZP", pdh=130.0, pdl=120.0, prev_close=125.0, last_price=110.0)
    assert "Ниже S2" in low.zone_label_ru


@pytest.mark.parametrize(
    ("ticker", "pdh", "pdl", "close", "last"),
    [
        ("", 10.0, 9.0, 9.5, 9.5),
        ("SBER", 9.0, 10.0, 9.5, 9.5),
        ("SBER", 0.0, 10.0, 9.5, 9.5),
        ("SBER", 10.0, 9.0, -1.0, 9.5),
    ],
)
def test_pivot_invalid_inputs_raise(ticker: str, pdh: float, pdl: float, close: float, last: float) -> None:
    with pytest.raises(ValueError, match=r"тикер|PDH"):
        compute_pivot_levels(ticker, pdh=pdh, pdl=pdl, prev_close=close, last_price=last)


def test_pivot_html_formatting() -> None:
    out = format_pivot_levels_html(
        compute_pivot_levels("SBER", pdh=280.0, pdl=260.0, prev_close=270.0, last_price=272.0)
    )
    assert "R2" in out
    assert "S2" in out
    assert "Pivot" in out
    assert "/pivot" in format_pivot_usage_html()

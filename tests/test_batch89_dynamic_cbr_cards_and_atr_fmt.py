"""Batch 89 tests: dynamic CBR key rate in /div & /bond cards, zero-safe _fmt_pp_2, /atr price fmt."""

from __future__ import annotations

from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    _fmt_pp_2,
    render_bond_yield_png,
    render_dividend_card_png,
)
from tinvest_signal_engine.domain.atr_stops import _fmt_price
from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield
from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math


def test_no_hardcoded_stale_cbr_16_constants_in_visual_cards() -> None:
    text = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "КС ЦБ 16" not in text
    assert "13.485" not in text


@pytest.mark.parametrize(
    ("val", "expected"),
    [
        (-0.001, "0.00 п.п."),
        (0.0, "0.00 п.п."),
        (1.25, "+1.25 п.п."),
        (-0.55, "-0.55 п.п."),
    ],
)
def test_fmt_pp_2_zero_safe(val: float, expected: str) -> None:
    assert _fmt_pp_2(val) == expected


def test_dividend_and_bond_cards_use_dynamic_cbr_default() -> None:
    div_res = compute_dividend_math(label="SBER", price=270.45, div_rub=34.8)
    assert div_res is not None
    assert render_dividend_card_png(div_res, updated_label="22:40 МСК").startswith(b"\x89PNG")

    bond_res = compute_bond_yield(price_pct=85.0, annual_coupon_rub=110.0, years_to_maturity=3.0)
    assert bond_res is not None
    assert render_bond_yield_png(bond_res, updated_label="22:40 МСК").startswith(b"\x89PNG")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (89.0, "89.00"),
        (3.571, "3.571"),
        (3.0, "3.00"),
        (3747.15, "3 747.15"),
    ],
)
def test_atr_fmt_price_consistent_decimals(value: float, expected: str) -> None:
    assert _fmt_price(value) == expected

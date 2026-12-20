"""Batch 279 tests: non-finite guard and sub-ruble zero-savings suppression in /tax."""

from __future__ import annotations

import math

import pytest

from tinvest_signal_engine.adapters.visual_cards import render_ru_tax_png
from tinvest_signal_engine.domain.ru_tax_calculator import (
    compute_ru_investment_tax,
    format_ru_tax_html,
)


@pytest.mark.parametrize(
    ("gross", "loss_offset"),
    [
        (math.nan, 0.0),
        (math.inf, 0.0),
        (100_000.0, math.nan),
        (100_000.0, math.inf),
    ],
)
def test_compute_ru_investment_tax_rejects_non_finite_inputs(
    gross: float,
    loss_offset: float,
) -> None:
    with pytest.raises(ValueError, match="конечным числом"):
        compute_ru_investment_tax(gross, loss_offset_rub=loss_offset)


def test_format_ru_tax_html_suppresses_sub_ruble_zero_savings() -> None:
    tiny = compute_ru_investment_tax(100_000.0, loss_offset_rub=1.0)
    assert tiny.tax_saved_by_loss_rub < 0.5
    assert "Экономия от сальдирования" not in format_ru_tax_html(tiny)

    prog = compute_ru_investment_tax(3_400_000.0, loss_offset_rub=500_000.0)
    prog_html = format_ru_tax_html(prog)
    assert "Экономия от сальдирования" in prog_html
    assert "75 000 ₽" in prog_html


def test_render_ru_tax_png_smoke_sub_ruble_and_progressive() -> None:
    for gross, loss_offset in ((100_000.0, 1.0), (3_400_000.0, 500_000.0)):
        res = compute_ru_investment_tax(gross, loss_offset_rub=loss_offset)
        png = render_ru_tax_png(res, updated_label="10:05 МСК")
        assert png.startswith(b"\x89PNG")

"""Batch 139 tests: zero-ellipsis /curve CBR subtitle, /tax sub-ruble guard, & /div LQDT benchmark."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.adapters.visual_cards import _load_font
from tinvest_signal_engine.domain.dividend_calculator import (
    compute_dividend_math,
    format_dividend_math_html,
)
from tinvest_signal_engine.domain.futures_curve_view import (
    format_carry_vs_cbr_detail_ru,
)
from tinvest_signal_engine.domain.ru_tax_calculator import (
    compute_ru_investment_tax,
    format_ru_tax_html,
)


@pytest.mark.parametrize(
    ("carry_pct", "key_rate", "expected"),
    [
        (6.8, 14.0, "к КС ЦБ 14.0%: -7.2 п.п. · ниже ставки ЦБ"),
        (15.5, 14.0, "к КС ЦБ 14.0%: +1.5 п.п. · выше ставки ЦБ"),
        (14.0, 14.0, "к КС ЦБ 14.0%: 0.0 п.п. · вровень со ставкой"),
        (-142.3, 14.0, "к КС ЦБ 14.0%: -156.3 п.п. · ниже ставки ЦБ"),
    ],
)
def test_format_carry_vs_cbr_detail_ru(carry_pct: float, key_rate: float, expected: str) -> None:
    assert format_carry_vs_cbr_detail_ru(carry_pct, key_rate_pct=key_rate) == expected


def test_curve_cbr_detail_subtitle_fits_kpi_card_without_ellipsis() -> None:
    from PIL import Image, ImageDraw

    f_kpi_sub = _load_font(15)
    probe = ImageDraw.Draw(Image.new("RGBA", (800, 60)))
    max_w = (1080 - 80 - 18) // 2 - 48  # 443 px
    for val in (6.8, 14.0, 15.5, -142.3, 49.6):
        txt = format_carry_vs_cbr_detail_ru(val, key_rate_pct=14.0)
        assert probe.textlength(txt, font=f_kpi_sub) <= max_w, f"Subtitle too wide: {txt!r}"


def test_ru_tax_hides_sub_ruble_offset_zero() -> None:
    tiny = format_ru_tax_html(compute_ru_investment_tax(1_000_000.0, loss_offset_rub=0.2))
    assert "-0 ₽" not in tiny
    assert "Сальдируемый убыток" not in tiny

    normal = format_ru_tax_html(compute_ru_investment_tax(3_400_000.0, loss_offset_rub=500_000.0))
    assert "Сальдируемый убыток" in normal
    assert "-500 000 ₽" in normal


def test_dividend_math_html_includes_lqdt_benchmark_spread() -> None:
    res = compute_dividend_math(label="SBER", price=270.0, div_rub=34.8, qty=100)
    assert res is not None
    below = format_dividend_math_html(res, lqdt_net_pct=11.74)
    assert "К LQDT (11.74% чистыми):" in below
    assert "п.п." in below
    assert "-" in below

    above = format_dividend_math_html(res, lqdt_net_pct=8.00)
    assert "К LQDT (8.00% чистыми):" in above
    assert "+" in above

    equal = format_dividend_math_html(res, lqdt_net_pct=res.net_yield_pct)
    assert "<b>0.00 п.п.</b>" in equal

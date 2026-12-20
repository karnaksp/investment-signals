"""Batch 277 tests: /bond subtitle & dynamic face value and custom LQDT benchmark labels."""

from __future__ import annotations

from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _format_bond_subtitle,
    _lqdt_benchmark_note,
    render_bond_yield_png,
    render_dividend_card_png,
)
from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield
from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math


def test_format_bond_subtitle_trims_coupon_and_pluralizes_years() -> None:
    def _res(coupon: float, years: float) -> SimpleNamespace:
        return SimpleNamespace(
            clean_price_rub=850.0,
            price_pct=85.0,
            annual_coupon_rub=coupon,
            coupons_per_year=2,
            years_to_maturity=years,
        )

    assert "Купон 120 ₽ (2×/год) · Срок 3 года" in _format_bond_subtitle(_res(120.0, 3.0))
    assert "Срок 1 год" in _format_bond_subtitle(_res(120.0, 1.0))
    assert "Срок 5 лет" in _format_bond_subtitle(_res(120.0, 5.0))
    frac = _format_bond_subtitle(_res(122.5, 2.5))
    assert "Купон 122.5 ₽" in frac
    assert "Срок 2.5 г." in frac
    assert "Купон 1 200 ₽" in _format_bond_subtitle(_res(1200.0, 3.0))


def test_lqdt_benchmark_note_default_vs_custom() -> None:
    assert _lqdt_benchmark_note(is_custom=False, key_rate_pct=14.0, variant="bond") == (
        "Фонд ликвидности при КС ЦБ 14%"
    )
    assert _lqdt_benchmark_note(is_custom=False, key_rate_pct=14.0, variant="div") == (
        "Фонд денежного рынка при КС ЦБ 14%"
    )
    assert _lqdt_benchmark_note(is_custom=True, key_rate_pct=14.0, variant="bond") == (
        "Пользовательский ориентир LQDT"
    )
    assert _lqdt_benchmark_note(is_custom=True, key_rate_pct=14.0, variant="div") == (
        "Пользовательский ориентир LQDT"
    )


def test_bond_and_div_render_smoke_with_custom_face_and_benchmark() -> None:
    bond_res = compute_bond_yield(85.0, 120.0, 3.0, face_value_rub=10000.0)
    bond_png = render_bond_yield_png(
        bond_res,
        lqdt_net_benchmark_pct=15.0,
        updated_label="10:00 МСК",
    )
    assert bond_png.startswith(b"\x89PNG")

    div_res = compute_dividend_math(label="SBER", price=271.32, div_rub=35.0)
    assert div_res is not None
    div_png = render_dividend_card_png(
        div_res,
        lqdt_net_benchmark_pct=15.0,
        updated_label="10:00 МСК",
    )
    assert div_png.startswith(b"\x89PNG")

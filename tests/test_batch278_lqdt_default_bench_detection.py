"""Batch 278 tests: value-based detection of default vs custom LQDT benchmark."""

from __future__ import annotations

from tinvest_signal_engine.adapters.visual_cards import (
    _is_custom_lqdt_benchmark,
    _lqdt_benchmark_note,
    render_bond_yield_png,
    render_dividend_card_png,
)
from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield
from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark
from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math


def test_is_custom_lqdt_benchmark_threshold() -> None:
    assert _is_custom_lqdt_benchmark(11.74, 11.74) is False
    assert _is_custom_lqdt_benchmark(11.742, 11.74) is False
    assert _is_custom_lqdt_benchmark(15.0, 11.74) is True
    assert _is_custom_lqdt_benchmark(10.0, 11.74) is True


def test_bond_and_div_explicit_default_bench_render_smoke() -> None:
    default_bench = compute_cbr_benchmark().mmf_net_annual_pct
    assert _lqdt_benchmark_note(
        is_custom=_is_custom_lqdt_benchmark(default_bench, default_bench),
        key_rate_pct=14.0,
        variant="bond",
    ) == "Фонд ликвидности при КС ЦБ 14%"

    bond_res = compute_bond_yield(85.0, 120.0, 3.0)
    bond_png = render_bond_yield_png(
        bond_res,
        lqdt_net_benchmark_pct=default_bench,
        updated_label="10:02 МСК",
    )
    assert bond_png.startswith(b"\x89PNG")

    div_res = compute_dividend_math(label="SBER", price=271.32, div_rub=35.0)
    assert div_res is not None
    div_png = render_dividend_card_png(
        div_res,
        lqdt_net_benchmark_pct=default_bench,
        updated_label="10:02 МСК",
    )
    assert div_png.startswith(b"\x89PNG")

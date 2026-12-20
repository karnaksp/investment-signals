"""Tests for /compound Russian round ticks, -100 pill, and milestone callouts (Batch 286)."""

from __future__ import annotations

import io
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _PILL_BG,
    _canvas_sign_pill,
    _compound_nice_ticks,
    _fmt_rub_compact_ru,
    render_compound_growth_png,
)
from tinvest_signal_engine.domain.compound_calculator import compute_compound_growth


def test_canvas_sign_pill_returns_100_tones_and_neutral_zero() -> None:
    pos_bg, pos_fg = _canvas_sign_pill(12.5)
    assert pos_bg == (209, 250, 229, 255)
    assert pos_fg == (5, 150, 105, 255)

    neg_bg, neg_fg = _canvas_sign_pill(-3.2)
    assert neg_bg == (254, 226, 226, 255)
    assert neg_fg == (185, 28, 28, 255)

    z_bg, _z_fg = _canvas_sign_pill(0.0, eps=0.05)
    assert z_bg == _PILL_BG


def test_fmt_rub_compact_ru_uses_russian_units_without_english_suffixes() -> None:
    assert _fmt_rub_compact_ru(850.0) == "850 ₽"
    assert _fmt_rub_compact_ru(500_000.0) == "500 тыс."
    assert _fmt_rub_compact_ru(1_500_000.0) == "1.5 млн"
    assert _fmt_rub_compact_ru(2_000_000.0) == "2 млн"
    assert _fmt_rub_compact_ru(3_000_000_000.0) == "3 млрд"
    assert _fmt_rub_compact_ru(1_200_000_000_000.0) == "1.2 трлн"

    for sample in (850.0, 500_000.0, 1_500_000.0, 3_000_000_000.0, 1_200_000_000_000.0):
        txt = _fmt_rub_compact_ru(sample)
        assert not any(bad in txt for bad in ("k", "M", "B", "T"))


def test_compound_nice_ticks_produces_round_bounded_grids() -> None:
    lo, hi, ticks = _compound_nice_ticks(500_000.0, 712_880.0 * 1.08)
    assert lo == 500_000.0
    assert hi >= 712_880.0 * 1.08
    assert ticks == (500_000.0, 600_000.0, 700_000.0, 800_000.0)

    lo_z, hi_z, ticks_z = _compound_nice_ticks(100_000.0, 100_000.0)
    assert lo_z < 100_000.0 < hi_z
    assert 2 <= len(ticks_z) <= 6

    lo_b, hi_b, ticks_b = _compound_nice_ticks(10_000_000.0, 3_040_000_000.0 * 1.08)
    assert lo_b == 0.0
    assert hi_b >= 3_040_000_000.0 * 1.08
    assert 2 <= len(ticks_b) <= 6


def test_render_compound_growth_png_header_pill_and_margins() -> None:
    res = compute_compound_growth(start_rub=500_000.0, monthly_pct=3.0, months=12)
    assert res is not None
    img = Image.open(io.BytesIO(render_compound_growth_png(res, updated_label="10:25 МСК"))).convert("RGB")
    assert img.size == (1080, 760)
    # Crisp emerald-100 header badge on #F2F5F9 canvas
    assert img.getpixel((1020, 44)) == (209, 250, 229)
    left_strip = img.crop((0, 150, 4, 460))
    assert all(p == (242, 245, 249) for p in left_strip.getdata())

    res_big = compute_compound_growth(start_rub=10_000_000.0, monthly_pct=10.0, months=60)
    assert res_big is not None
    img_big = Image.open(io.BytesIO(render_compound_growth_png(res_big))).convert("RGB")
    assert img_big.size == (1080, 760)
    left_strip_big = img_big.crop((0, 150, 4, 460))
    assert all(p == (242, 245, 249) for p in left_strip_big.getdata())

    res_zero = SimpleNamespace(
        start_rub=100_000.0,
        monthly_pct=0.0,
        months=12,
        final_rub=100_000.0,
        total_profit_rub=0.0,
        total_return_pct=0.0,
        net_after_ndfl_rub=100_000.0,
        milestones=(),
    )
    img_zero = Image.open(io.BytesIO(render_compound_growth_png(res_zero))).convert("RGB")
    assert img_zero.getpixel((1020, 44)) == (226, 232, 240)

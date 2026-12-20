"""Tests for /avg leg row vertical balance and top card fill harmony (Batch 285)."""

from __future__ import annotations

import io
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _avg_entry_leg_layout,
    render_avg_entry_png,
)


def _sample_result(legs: tuple[tuple[float, float], ...]) -> SimpleNamespace:
    total_qty = sum(q for _, q in legs)
    total_cost = sum(p * q for p, q in legs)
    avg_px = total_cost / total_qty if total_qty else 0.0
    first_px = legs[0][0] if legs else 0.0
    delta_pct = ((avg_px / first_px) - 1.0) * 100.0 if first_px else 0.0
    return SimpleNamespace(
        legs_count=len(legs),
        total_qty=total_qty,
        total_cost_rub=total_cost,
        avg_price=avg_px,
        breakeven_long=avg_px * 1.0008,
        delta_vs_first_pct=delta_pct,
        legs=legs,
    )


def test_avg_entry_leg_layout_centers_few_rows_and_fits_six() -> None:
    body_y0, body_h = 344, 234
    body_y1 = body_y0 + body_h

    for n in (1, 2, 3):
        start_y, row_h = _avg_entry_leg_layout(body_y0, body_h, n)
        assert row_h == 76
        end_y = start_y + n * row_h
        assert start_y >= body_y0
        assert end_y <= body_y1
        assert abs((start_y - body_y0) - (body_y1 - end_y)) <= 1

    for n in (4, 5, 6):
        start_y, row_h = _avg_entry_leg_layout(body_y0, body_h, n)
        assert 38 <= row_h <= 58
        end_y = start_y + n * row_h
        assert start_y >= body_y0
        assert end_y <= body_y1


def test_render_avg_entry_png_preserves_canvas_and_centers_two_legs() -> None:
    for n in (1, 2, 3, 6):
        legs = tuple((310.0 - i * 5.0, 100.0) for i in range(n))
        png = render_avg_entry_png(_sample_result(legs))
        img = Image.open(io.BytesIO(png)).convert("RGB")
        assert img.size == (1080, 760)

    legs_2 = ((310.0, 100.0), (300.0, 100.0))
    img2 = Image.open(io.BytesIO(render_avg_entry_png(_sample_result(legs_2)))).convert("RGB")
    # With 2 legs centered inside y=344..578 (row_h=76, start_y=385), row 2 bar
    # sits around y=499 (y=490..508) instead of ending above y=460.
    green_pixels_lower_half = sum(
        1
        for x in range(440, 780)
        for y in range(485, 515)
        if img2.getpixel((x, y)) == (16, 185, 129)
    )
    assert green_pixels_lower_half > 2000


def test_render_avg_entry_png_keeps_header_pill_100_and_top_box_50() -> None:
    legs = ((310.0, 100.0), (300.0, 100.0))
    img = Image.open(io.BytesIO(render_avg_entry_png(_sample_result(legs)))).convert("RGB")

    # Header pill near top-right on #F2F5F9 canvas keeps crisp emerald-100 fill.
    header_pill_rgb = img.getpixel((1030, 38))
    assert header_pill_rgb == (209, 250, 229)

    # Middle KPI box inside the white top card uses soft emerald-50 fill.
    mid_box_rgb = img.getpixel((420, 150))
    assert mid_box_rgb == (236, 253, 245)

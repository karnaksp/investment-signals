"""Tests for /pnl right timestamp, net ROI subtitle, and sqrt waterfall bars (Batch 287)."""

from __future__ import annotations

import io
import math

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _pnl_net_return_pct,
    _pnl_waterfall_bar_frac,
    render_trade_pnl_png,
)
from tinvest_signal_engine.domain.trade_math import compute_trade_pnl


def test_pnl_net_return_pct_handles_normal_loss_zero_and_non_finite() -> None:
    assert _pnl_net_return_pct(1283.0, 31_000.0) == pytest.approx((1283.0 / 31_000.0) * 100.0)
    assert _pnl_net_return_pct(-525.0, 31_000.0) == pytest.approx((-525.0 / 31_000.0) * 100.0)
    assert _pnl_net_return_pct(100.0, 0.0) == 0.0
    assert _pnl_net_return_pct(100.0, -50.0) == 0.0
    assert _pnl_net_return_pct(math.nan, 31_000.0) == 0.0
    assert _pnl_net_return_pct(100.0, math.inf) == 0.0


def test_pnl_waterfall_bar_frac_sqrt_compresses_and_suppresses_sub_ruble() -> None:
    assert _pnl_waterfall_bar_frac(0.0, 1500.0) == 0.0
    assert _pnl_waterfall_bar_frac(0.49, 1500.0) == 0.0
    assert _pnl_waterfall_bar_frac(1500.0, 1500.0) == pytest.approx(1.0)
    assert _pnl_waterfall_bar_frac(100.0, 0.0) == 0.0
    comm_frac = _pnl_waterfall_bar_frac(25.0, 1500.0)
    assert comm_frac == pytest.approx(math.sqrt(25.0 / 1500.0))
    assert comm_frac > 0.12  # Clearly visible vs linear 0.017


def test_render_trade_pnl_png_waterfall_bars_and_zero_tax_empty_track() -> None:
    win = compute_trade_pnl(entry_price=310.0, exit_price=325.0, qty=100.0, side="long")
    assert win is not None
    img_win = Image.open(io.BytesIO(render_trade_pnl_png(win, updated_label="10:30 МСК"))).convert("RGB")
    assert img_win.size == (1080, 760)
    assert img_win.getpixel((1030, 44)) == (209, 250, 229)

    # Row centers inside cy0=312..cy1=594 (row_h=62, start y=329):
    # row 0: y_mid=360 (gross green), row 1: y_mid=422 (comm amber),
    # row 2: y_mid=484 (tax red), row 3: y_mid=546 (net green dark).
    assert img_win.getpixel((520, 360)) == (16, 185, 129)
    assert img_win.getpixel((505, 422)) == (245, 158, 11)
    assert img_win.getpixel((520, 484)) == (239, 68, 68)
    assert img_win.getpixel((520, 546)) == (5, 150, 105)

    loss = compute_trade_pnl(entry_price=310.0, exit_price=300.0, qty=100.0, side="long")
    assert loss is not None
    assert loss.tax_rub == 0.0
    img_loss = Image.open(io.BytesIO(render_trade_pnl_png(loss, updated_label="10:30 МСК"))).convert("RGB")
    assert img_loss.size == (1080, 760)
    # Zero tax row MUST show ONLY the empty slate track (zero red/amber pixels).
    tax_red_pixels = sum(
        1
        for x in range(490, 790)
        for y in range(477, 491)
        if img_loss.getpixel((x, y)) in {(239, 68, 68), (245, 158, 11)}
    )
    assert tax_red_pixels == 0

    short_win = compute_trade_pnl(entry_price=325.0, exit_price=310.0, qty=100.0, side="short")
    assert short_win is not None
    img_short = Image.open(io.BytesIO(render_trade_pnl_png(short_win, updated_label="10:30 МСК"))).convert("RGB")
    assert img_short.getpixel((1030, 44)) == (254, 226, 226)

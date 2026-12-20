"""Batch 141 tests: exact /fx cross-vs-Si spread conversion fixing live sign inversion."""

from __future__ import annotations

import math
from datetime import date

from tinvest_signal_engine.adapters.visual_cards import render_fx_contour_png
from tinvest_signal_engine.domain.fx_contour import (
    _fmt_pct_2,
    compute_fx_contour_snapshot,
    cross_vs_si_spread_pct,
    format_fx_contour_html,
)


def test_cross_vs_si_spread_pct_algebraic_identities() -> None:
    assert cross_vs_si_spread_pct(None) is None

    # Si=85.03 above cross=84.74 -> cross vs Si must be negative
    si, cross = 85.03, 84.74
    si_vs_cross = ((si - cross) / cross) * 100.0
    expected_cross_vs_si = ((cross - si) / si) * 100.0
    converted = cross_vs_si_spread_pct(si_vs_cross)
    assert converted is not None
    assert math.isclose(converted, expected_cross_vs_si, rel_tol=0.0, abs_tol=1e-9)
    assert converted < 0

    # Si=84.00 below cross=85.00 -> cross vs Si must be positive
    si2, cross2 = 84.00, 85.00
    si_vs_cross2 = ((si2 - cross2) / cross2) * 100.0
    expected2 = ((cross2 - si2) / si2) * 100.0
    converted2 = cross_vs_si_spread_pct(si_vs_cross2)
    assert converted2 is not None
    assert math.isclose(converted2, expected2, rel_tol=0.0, abs_tol=1e-9)
    assert converted2 > 0

    tiny = cross_vs_si_spread_pct(-0.001)
    assert tiny is not None
    assert _fmt_pct_2(tiny) == "0.00%"


def test_fx_contour_html_and_png_show_correct_cross_vs_si_sign() -> None:
    moex_prices: dict[str, object] = {
        "SIH7_SPBFUT": {"last": 85_030.0},
        "CRH7_SPBFUT": {"last": 12.6565},
        "EUH7_SPBFUT": {"last": 91_190.0},
        "GLH7_SPBFUT": {"last": 10_215.0},
    }
    global_quotes = [
        {"symbol": "CNY=X", "price": 6.6950},
        {"symbol": "GC=F", "price": 3677.9},
    ]
    snap = compute_fx_contour_snapshot(moex_prices, global_quotes, today=date(2026, 12, 20))
    assert snap.spread_si_vs_cny_pct is not None
    assert snap.spread_si_vs_cny_pct > 0
    assert snap.spread_gold_vs_si_pct is not None
    assert snap.spread_gold_vs_si_pct > 0

    html_out = format_fx_contour_html(snap)
    assert "CR × USD/CNY" in html_out
    assert "(к Si: <b>-0.3" in html_out
    assert "(к Si: <b>+0.3" not in html_out
    assert "(к Si: <b>+1.6" in html_out

    png = render_fx_contour_png(snap, session_label="WEEKEND_SESSION", updated_label="02:25 МСК")
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png) > 5000

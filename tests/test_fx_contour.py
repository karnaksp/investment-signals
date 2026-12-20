"""Tests for closed Russian-contour FX parity monitor (/fx)."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.fx_contour import (
    compute_fx_contour_snapshot,
    format_fx_contour_html,
)


def test_fx_contour_with_live_realistic_quotes() -> None:
    moex_prices = {
        "SIH7_SPBFUT": {"last": 84994.5},
        "CRH7_SPBFUT": {"last": 12.6585},
        "EUH7_SPBFUT": {"last": 91093.0},
        "GLH7_SPBFUT": {"last": 10204.4},
    }
    global_quotes = [
        {"symbol": "CNY=X", "price": 6.7034},
        {"symbol": "GC=F", "price": 3677.9},
    ]
    snap = compute_fx_contour_snapshot(moex_prices, global_quotes)
    assert snap.si_usdrub == pytest.approx(84.9945, rel=1e-4)
    assert snap.eu_eurrub == pytest.approx(91.093, rel=1e-4)
    assert snap.cross_usdrub_via_cny == pytest.approx(12.6585 * 6.7034, rel=1e-4)
    assert snap.gold_implied_usdrub is not None
    assert snap.gold_implied_usdrub == pytest.approx(86.298, rel=1e-3)
    assert snap.spread_gold_vs_si_pct is not None
    assert snap.spread_gold_vs_si_pct > 1.0
    assert "премия" in snap.verdict_ru.lower()

    out = format_fx_contour_html(snap)
    assert "SIH7" in out
    assert "CRH7" in out
    assert "GLH7" in out
    assert "COMEX" in out


def test_fx_contour_empty_inputs() -> None:
    snap = compute_fx_contour_snapshot({}, [])
    assert snap.si_usdrub is None
    assert "Валютный паритет РФ" in format_fx_contour_html(snap)

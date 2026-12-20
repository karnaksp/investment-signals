"""Unit tests for Stage 20 /vol MOEX volatility and PDH/PDL breakout scanner."""

from __future__ import annotations

from tinvest_signal_engine.domain.volatility_scanner import (
    format_volatility_scan_html,
    scan_moex_volatility,
)


def test_scan_moex_volatility_breakouts_and_ranges() -> None:
    prices = {
        "SBER_TQBR": {"last": 310.0, "change_pct": 2.5},
        "GAZP_TQBR": {"last": 128.0, "change_pct": -1.8},
        "VTBR_TQBR": {"last": 82.0, "change_pct": 0.1},
        "BAD_TQBR": {"last": 0.0, "change_pct": 0.0},
        "ZERO_LVL_TQBR": {"last": 50.0, "change_pct": 0.5},
    }
    levels = {
        "SBER_TQBR": {"pdh": 305.0, "pdl": 295.0, "prev_close": 300.0},
        "GAZP_TQBR": {"pdh": 134.0, "pdl": 130.0, "prev_close": 132.0},
        "VTBR_TQBR": {"pdh": 82.4, "pdl": 81.8, "prev_close": 82.0},
        "ZERO_LVL_TQBR": {"pdh": 0.0, "pdl": 0.0, "prev_close": 50.0},
    }
    snap = scan_moex_volatility(prices, levels, top_n=5)
    assert snap.total_scanned == 3
    assert len(snap.breakouts_up) == 1
    assert snap.breakouts_up[0].ticker == "SBER"
    assert len(snap.breakouts_down) == 1
    assert snap.breakouts_down[0].ticker == "GAZP"
    assert snap.widest_range[0].ticker == "SBER"
    assert snap.tightest_coil[0].ticker == "VTBR"

    html_out = format_volatility_scan_html(snap)
    assert "SBER" in html_out
    assert "выше PDH" in html_out
    assert "GAZP" in html_out
    assert "ниже PDL" in html_out
    assert "VTBR" in html_out


def test_scan_moex_volatility_empty() -> None:
    snap = scan_moex_volatility({}, {})
    assert snap.total_scanned == 0
    assert "обновляются" in format_volatility_scan_html(snap)


def test_stage244_volatility_uncapped_totals_when_capped_by_top_n() -> None:
    prices = {f"T{i}_TQBR": {"last": 90.0 - i, "change_pct": -1.5} for i in range(7)}
    levels = {f"T{i}_TQBR": {"pdh": 110.0, "pdl": 100.0, "prev_close": 105.0} for i in range(7)}
    snap = scan_moex_volatility(prices, levels, top_n=5)
    assert len(snap.breakouts_down) == 5
    assert snap.total_breakouts_down == 7
    assert snap.total_breakouts_up == 0

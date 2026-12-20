"""Tests for MOEX PDH/PDL breakout & near-level radar."""

from __future__ import annotations

from tinvest_signal_engine.domain.breakout_radar import (
    format_breakout_radar_html,
    scan_pdh_pdl_breakouts,
)


def test_scan_pdh_pdl_breakouts_and_near_levels() -> None:
    prices = {
        "SBER_TQBR": {"last": 285.6, "change_pct": 2.0},   # +2.0% above PDH 280
        "LKOH_TQBR": {"last": 7100.0, "change_pct": 1.5},  # +1.43% above PDH 7000
        "GAZP_TQBR": {"last": 117.6, "change_pct": -2.0},  # -2.0% below PDL 120
        "VTBR_TQBR": {"last": 99.8, "change_pct": 0.4},    # -0.20% inside PDH 100
        "GMKN_TQBR": {"last": 105.0, "change_pct": 0.1},   # far inside 100..110
    }
    levels = {
        "SBER_TQBR": {"pdh": 280.0, "pdl": 270.0, "last": 285.6},
        "LKOH_TQBR": {"pdh": 7000.0, "pdl": 6800.0, "last": 7100.0},
        "GAZP_TQBR": {"pdh": 125.0, "pdl": 120.0, "last": 117.6},
        "VTBR_TQBR": {"pdh": 100.0, "pdl": 95.0, "last": 99.8},
        "GMKN_TQBR": {"pdh": 110.0, "pdl": 100.0, "last": 105.0},
    }
    scan = scan_pdh_pdl_breakouts(prices, levels, near_threshold_pct=0.40, top_n=5)
    assert scan.scanned_count == 5
    assert [it.ticker for it in scan.above_pdh] == ["SBER", "LKOH"]
    assert [it.ticker for it in scan.below_pdl] == ["GAZP"]
    assert [it.ticker for it in scan.near_levels] == ["VTBR"]
    assert scan.near_levels[0].level_name == "PDH"

    out = format_breakout_radar_html(scan)
    assert "SBER" in out
    assert "GAZP" in out
    assert "VTBR" in out


def test_scan_pdh_pdl_empty() -> None:
    scan = scan_pdh_pdl_breakouts({}, {})
    assert scan.scanned_count == 0
    assert "спокойно" in format_breakout_radar_html(scan)


def test_stage244_uncapped_totals_when_capped_by_top_n() -> None:
    prices = {f"T{i}_TQBR": {"last": 90.0 - i, "change_pct": -1.5} for i in range(7)}
    levels = {f"T{i}_TQBR": {"pdh": 110.0, "pdl": 100.0, "last": 90.0 - i} for i in range(7)}
    scan = scan_pdh_pdl_breakouts(prices, levels, top_n=5)
    assert len(scan.below_pdl) == 5
    assert scan.total_below_pdl == 7
    assert scan.total_above_pdh == 0
    assert scan.total_near_levels == 0

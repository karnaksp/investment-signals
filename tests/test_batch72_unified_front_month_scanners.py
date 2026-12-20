"""Unit tests for Batch 72 (Stages 295-298): unified front-month FORTS across breakouts/vol/breadth & heatmap -0.0%."""

from __future__ import annotations

from tinvest_signal_engine.adapters.visual_cards import render_moex_heatmap_png
from tinvest_signal_engine.domain.breakout_radar import scan_pdh_pdl_breakouts
from tinvest_signal_engine.domain.chart_models import (
    build_breadth_summary_data,
    build_movers_chart_data,
    build_sector_heatmap,
)
from tinvest_signal_engine.domain.volatility_scanner import scan_moex_volatility


def _sample_market() -> tuple[dict[str, dict[str, float]], dict[str, dict[str, float]]]:
    prices = {
        "SBER_TQBR": {"last": 270.5, "change_pct": 0.4},
        "TATN_TQBR": {"last": 610.0, "change_pct": -0.02},
        "NAH7_SPBFUT": {"last": 28181.5, "change_pct": 0.89},
        "NAM7_SPBFUT": {"last": 28500.0, "change_pct": 0.94},
        "PDH7_SPBFUT": {"last": 945.9, "change_pct": 0.30},
        "PDM7_SPBFUT": {"last": 955.0, "change_pct": 0.35},
        "SIH7_SPBFUT": {"last": 85032.5, "change_pct": 0.07},
        "SIU7_SPBFUT": {"last": 87900.0, "change_pct": -3.11},
        "CRH7_SPBFUT": {"last": 12.65, "change_pct": -0.10},
        "CRU7_SPBFUT": {"last": 13.00, "change_pct": -0.20},
    }
    levels = {
        "SBER_TQBR": {"pdh": 272.0, "pdl": 268.0, "prev_close": 269.4},
        "TATN_TQBR": {"pdh": 615.0, "pdl": 605.0, "prev_close": 610.1},
        "NAH7_SPBFUT": {"pdh": 28000.0, "pdl": 27500.0, "prev_close": 27930.0},
        "NAM7_SPBFUT": {"pdh": 28300.0, "pdl": 27800.0, "prev_close": 28230.0},
        "PDH7_SPBFUT": {"pdh": 945.0, "pdl": 930.0, "prev_close": 943.0},
        "PDM7_SPBFUT": {"pdh": 950.0, "pdl": 940.0, "prev_close": 951.6},
        "SIH7_SPBFUT": {"pdh": 86000.0, "pdl": 84000.0, "prev_close": 84970.0},
        "SIU7_SPBFUT": {"pdh": 87910.0, "pdl": 87500.0, "prev_close": 87800.0},
        "CRH7_SPBFUT": {"pdh": 12.80, "pdl": 12.50, "prev_close": 12.66},
        "CRU7_SPBFUT": {"pdh": 13.02, "pdl": 12.98, "prev_close": 13.00},
    }
    return prices, levels


def test_breakout_radar_excludes_far_month_forts_duplicates() -> None:
    prices, levels = _sample_market()
    scan = scan_pdh_pdl_breakouts(prices, levels)
    up_tickers = {x.ticker for x in scan.above_pdh}
    near_tickers = {x.ticker for x in scan.near_levels}
    assert up_tickers == {"NAH7", "PDH7"}
    assert scan.total_above_pdh == 2
    assert "NAM7" not in up_tickers
    assert "PDM7" not in up_tickers
    assert "SIU7" not in near_tickers
    assert scan.scanned_count == 6


def test_volatility_scanner_excludes_far_month_forts_from_coils_and_breakouts() -> None:
    prices, levels = _sample_market()
    vol = scan_moex_volatility(prices, levels)
    all_seen = {
        *(x.ticker for x in vol.breakouts_up),
        *(x.ticker for x in vol.breakouts_down),
        *(x.ticker for x in vol.widest_range),
        *(x.ticker for x in vol.tightest_coil),
    }
    for far in ("NAM7", "PDM7", "SIU7", "CRU7"):
        assert far not in all_seen
    assert vol.total_scanned == 6
    assert vol.total_breakouts_up == 2


def test_breadth_matches_movers_heatmap_breakouts_and_vol_universe() -> None:
    prices, levels = _sample_market()
    breadth = build_breadth_summary_data(prices, levels)
    movers = build_movers_chart_data(prices)
    hm = build_sector_heatmap(prices)
    br = scan_pdh_pdl_breakouts(prices, levels)
    vol = scan_moex_volatility(prices, levels)

    assert breadth is not None
    assert movers is not None
    assert breadth.total == movers.total_instruments == hm.total_instruments == br.scanned_count == vol.total_scanned == 6
    assert breadth.advancing == movers.advancing == hm.advancing
    assert breadth.declining == movers.declining == hm.declining
    assert breadth.above_pdh == br.total_above_pdh == vol.total_breakouts_up == 2
    assert breadth.below_pdl == br.total_below_pdl == vol.total_breakouts_down == 0


def test_heatmap_png_renders_near_zero_change_cleanly() -> None:
    prices, _ = _sample_market()
    hm = build_sector_heatmap(prices, session_label="Тест")
    png = render_moex_heatmap_png(hm)
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(png) > 10_000

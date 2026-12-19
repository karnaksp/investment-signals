"""Batch 88 tests: actual Dec 2026 CBR key rate (14.0%) and /breakouts + /vol polish."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.domain.breakout_radar import (
    BreakoutItem,
    BreakoutRadarScan,
    _fmt_px,
    format_breakout_radar_html,
)
from tinvest_signal_engine.domain.cbr_benchmark import (
    DEFAULT_CBR_KEY_RATE_PCT,
    compute_cbr_benchmark,
    format_cbr_benchmark_html,
    format_cbr_usage_html,
)
from tinvest_signal_engine.domain.volatility_scanner import (
    RangeItem,
    VolatilityScanSnapshot,
    format_volatility_scan_html,
)


def test_cbr_default_14_and_zero_safe_alpha() -> None:
    assert DEFAULT_CBR_KEY_RATE_PCT == 14.0
    res = compute_cbr_benchmark()
    assert res.mmf_gross_pct == pytest.approx(13.5)
    assert res.mmf_net_annual_pct == pytest.approx(13.5 * 0.87)
    assert res.equity_hurdle_annual_pct == pytest.approx(18.5)
    assert "14%" in format_cbr_usage_html()

    # Near-zero negative alpha should render "0.00 п.п.", never "-0.00 п.п."
    near_zero = compute_cbr_benchmark(14.0, target_yield_pct=13.499)
    html_out = format_cbr_benchmark_html(near_zero)
    assert "-0.00 п.п." not in html_out
    assert "0.00 п.п." in html_out


def test_breakout_radar_fmt_px_prev_session_and_zero_safe() -> None:
    assert _fmt_px(89.0) == "89.00"
    assert _fmt_px(3.571) == "3.571"
    assert _fmt_px(3.0) == "3.00"
    assert _fmt_px(270.5) == "270.50"

    empty_scan = BreakoutRadarScan((), (), (), scanned_count=69)
    assert "диапазона пред. сессии" in format_breakout_radar_html(empty_scan)

    nz_scan = BreakoutRadarScan(
        above_pdh=(),
        below_pdl=(),
        near_levels=(BreakoutItem("SBER", 274.69, "PDH", 274.693, -0.001),),
        scanned_count=69,
    )
    out = format_breakout_radar_html(nz_scan)
    assert "-0.00%" not in out
    assert "0.00%" in out


def test_volatility_scanner_prev_session_and_zero_safe() -> None:
    snap = VolatilityScanSnapshot(
        breakouts_up=(),
        breakouts_down=(),
        widest_range=(RangeItem("BMF7", 90.5, 2.1, -0.001),),
        tightest_coil=(),
        total_scanned=69,
    )
    out = format_volatility_scan_html(snap)
    assert "диапазона пред. сессии" in out
    assert "-0.00%" not in out
    assert "0.00%" in out
